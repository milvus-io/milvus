"""T14: cancel the dedicated segment-wait failpoint before native search starts."""

import json
import re
import subprocess
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from os import environ
from pathlib import Path
from time import monotonic, sleep
from uuid import uuid4

import pytest
from common.common_type import CaseLabel
from milvus_client.running_requests_helpers import TOPK, search_collection
from pymilvus import MilvusClient, MilvusException


@pytest.mark.tags(CaseLabel.L3)
def test_running_requests_cancel_controlled_segment_wait(token):
    plan_path = environ.get("MILVUS_RUNNING_REQUEST_SEGMENT_WAIT_PLAN")
    if not plan_path:
        pytest.skip("Requires the dedicated T14 segment-wait failpoint image")
    plan = json.loads(Path(plan_path).read_text())
    a, b = plan["proxy_uris"]
    assert a != b

    def kube(*args):
        return subprocess.run(
            ["kubectl", "-n", plan["namespace"], *args], check=True, capture_output=True, text=True, timeout=10
        ).stdout

    worker = plan["worker"]
    container = worker.get("container", "querynode")
    trace = uuid4().hex
    reason = f"t14-controlled-{trace}"
    marker = f"/tmp/milvus-rr-t14-{trace}.armed"
    collection = f"running_requests_segment_wait_{trace}"

    def command(*args):
        return kube("exec", worker["pod"], "-c", container, "--", *args)

    def wait_event(message):
        deadline = monotonic() + 18
        while monotonic() < deadline:
            lines = [
                line
                for line in kube("logs", worker["pod"], "-c", container, "--since=2m").splitlines()
                if f"[traceID={trace}]" in line
            ]
            matches = [line for line in lines if message in line]
            if matches:
                assert len(matches) == 1
                return matches[0], lines
            sleep(0.1)
        pytest.fail(f"Missing QueryNode event {message!r} for {trace}")

    with (
        closing(MilvusClient(a, token=token, dedicated=True)) as app,
        closing(MilvusClient(b, token=token, dedicated=True)) as operator,
        search_collection(app, collection, rows=3000) as vectors,
    ):

        def search(client, **kwargs):
            return client.search(
                collection,
                vectors[:1],
                anns_field="vector",
                limit=TOPK,
                search_params={"metric_type": "L2"},
                timeout=30,
                **kwargs,
            )

        baseline = search(operator)
        command("touch", marker)
        try:
            with ThreadPoolExecutor(1) as pool:
                call = pool.submit(search, app, client_request_id=trace)
                started, _ = wait_event("T14 segment wait entered")
                snapshot = operator.list_running_requests(collection_name=collection, timeout=10)
                assert snapshot.complete and len(snapshot.node_results) == 2
                (row,) = snapshot.requests
                assert row.trace_id == trace and not call.done()
                result = operator.cancel_requests([row.request_id], reason=reason, timeout=10)
                assert len(result.node_results) == 2 and all(
                    node.answered and not node.unimplemented for node in result.node_results
                )
                assert [item.request_id for item in result.canceled] == [row.request_id]
                assert not result.not_found and not result.undetermined
                with pytest.raises(MilvusException) as error:
                    call.result(timeout=30)
                assert error.value.code == 3002 and reason in error.value.message
                stopped, lines = wait_event("T14 segment wait exited on cancellation")
                for field in ("segmentID", "spanID"):
                    pattern = rf"\[{field}=([^\]]+)\]"
                    assert re.search(pattern, started)[1] == re.search(pattern, stopped)[1]
                assert "context canceled" in stopped
                assert not any('"search segment..."' in line or "PhyVectorSearchNode" in line for line in lines)
                final = operator.list_running_requests(collection_name=collection, timeout=10)
                assert final.complete and not final.requests
        finally:
            command("rm", "-f", marker)
        assert search(operator) == baseline
