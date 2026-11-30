"""Cancel a selected member of an observed legacy QueryNode search group."""

import json
from concurrent.futures import ThreadPoolExecutor
from os import environ
from threading import Barrier
from time import monotonic, sleep, time
from uuid import uuid4

import pytest
from common.common_type import CaseLabel
from milvus_client.running_requests_checkpoints import checkpoint_pod
from milvus_client.running_requests_helpers import TOPK, management_records, search_collection, search_for_management
from milvus_client.running_requests_helpers import management_clients as management_clients
from pymilvus import MilvusException

GROUP_GATE = "/tmp/milvus-rr19/t10"


@pytest.mark.tags(CaseLabel.L1)
@pytest.mark.parametrize(("member", "phase"), [("leader", "queued"), ("member", "executing")])
def test_cancel_selected_legacy_search_group_member(member, phase, management_clients):
    if environ.get("RR_QUERY_PATH") != "legacy":
        pytest.skip("Requires the legacy QueryNode merge path and its checkpoint image")
    assert not environ.get("PYTEST_XDIST_WORKER"), "The group checkpoint uses one shared gate; run serially"
    node = checkpoint_pod("querynode")
    app, other = management_clients
    collection = f"running_requests_l1_{uuid4().hex}"
    reason = f"merged-cancel-{uuid4().hex}"
    traces = [uuid4().hex, uuid4().hex]

    def events():
        output = node.run("cat", f"{GROUP_GATE}.jsonl", check=False)
        if output.returncode:
            assert output.returncode == 1 and "No such file" in output.stderr, output.stderr
            return []
        return [json.loads(line) for line in output.stdout.splitlines() if line.strip()]

    def wait_for(predicate, description):
        deadline = monotonic() + 30
        while monotonic() < deadline:
            result = predicate(events())
            if result:
                return result
            sleep(0.05)
        pytest.fail(f"No QueryNode evidence for {description}")

    expr = "id >= 0"
    with search_collection(app, collection) as vectors, ThreadPoolExecutor(max_workers=2) as pool:
        baseline = search_for_management(other, collection, vectors[:1], expr)[0]
        assert len(baseline) == TOPK
        collection_id = int(app.describe_collection(collection, timeout=15)["collection_id"])
        config = {"collection_id": collection_id, "expires": int(time()) + 120, "stage": phase}
        node.run("mkdir", "-p", "/tmp/milvus-rr19")
        files = [f"{GROUP_GATE}{suffix}" for suffix in (".json", ".release", ".finish", ".jsonl")]
        node.run("rm", "-f", *files)
        node.run("tee", f"{GROUP_GATE}.json", input_text=json.dumps(config))
        start = Barrier(2, timeout=10)

        def invoke(client, trace):
            start.wait()
            return client.search(
                collection,
                vectors[:1],
                anns_field="vector",
                limit=TOPK,
                search_params={"metric_type": "L2"},
                consistency_level="Eventually",
                client_request_id=trace,
                timeout=90,
            )

        try:
            calls = {trace: pool.submit(invoke, client, trace) for trace, client in zip(traces, (app, other))}
            merged = wait_for(
                lambda rows: next(
                    (row for row in rows if row["event"] == "merged" and set(row["traces"]) == set(traces)),
                    None,
                ),
                "both searches merged in the same group",
            )
            assert merged["group_id"] and merged["leader_trace"] in traces, merged
            records = {row.trace_id: row for row in management_records(other, collection_name=collection)}
            assert records.keys() == set(traces), records
            assert len({row.request_id for row in records.values()}) == 2
            assert all(row.type == "Search" and row.cancellable for row in records.values())
            leader = merged["leader_trace"]
            target = leader if member == "leader" else next(trace for trace in traces if trace != leader)
            survivor = next(trace for trace in traces if trace != target)
            request_id = records[target].request_id
            if phase == "executing":
                node.run("touch", f"{GROUP_GATE}.release")
                wait_for(lambda rows: any(row["event"] == "executing" for row in rows), "group execution")

            canceled = other.cancel_requests([request_id], reason=reason, timeout=10)
            assert [row.request_id for row in canceled.canceled] == [request_id], canceled
            assert canceled.not_found == canceled.undetermined == [], canceled
            if phase == "queued":
                wait_for(
                    lambda rows: any(row["event"] == "cancel_arrived" and row["trace"] == target for row in rows),
                    "cancellation reaching the queued group",
                )
            node.run("touch", f"{GROUP_GATE}.release", f"{GROUP_GATE}.finish")

            with pytest.raises(MilvusException) as error:
                calls[target].result(timeout=90)
            assert error.value.code == 3002 and reason in error.value.message
            hits = calls[survivor].result(timeout=90)[0]
            assert [hit["id"] for hit in hits] == [hit["id"] for hit in baseline]
            assert [hit["distance"] for hit in hits] == pytest.approx([hit["distance"] for hit in baseline])
            wait_for(
                lambda rows: set(traces) <= {row["trace"] for row in rows if row["event"] in ("done", "pruned")},
                "both group members draining",
            )
            if phase == "queued":
                assert any(row["event"] == "pruned" and row["trace"] == target for row in events())
            assert not management_records(other, collection_name=collection)
        finally:
            node.run("touch", f"{GROUP_GATE}.release", f"{GROUP_GATE}.finish")
            node.run("rm", "-f", *files)
