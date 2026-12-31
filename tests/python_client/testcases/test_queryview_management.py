import threading
import time
import uuid

import pytest
from common.common_type import CaseLabel
from common.compaction_utils import wait_for_compaction_eligible_segments
from pymilvus import DataType, MilvusClient


@pytest.fixture
def management_collection(request):
    name = "qv_management_" + uuid.uuid4().hex
    host = request.config.getoption("--host")
    port = request.config.getoption("--port")
    token = request.config.getoption("--token")
    client = MilvusClient(uri=f"http://{host}:{port}", token=token)
    schema = client.create_schema(auto_id=False)
    schema.add_field("id", DataType.INT64, is_primary=True)
    schema.add_field("vector", DataType.FLOAT_VECTOR, dim=4)
    client.create_collection(name, schema=schema, shards_num=2, consistency_level="Strong")
    index_params = client.prepare_index_params()
    index_params.add_index("vector", index_type="FLAT", metric_type="L2")
    client.create_index(name, index_params)
    try:
        yield client, name
    finally:
        client.drop_collection(name)
        client.close()


@pytest.mark.tags(CaseLabel.L1)
def test_queryview_manual_balance_keeps_queries_available(management_collection):
    client, name = management_collection
    client.insert(name, [{"id": i, "vector": [float(i), 0.0, 0.0, 0.0]} for i in range(100)])
    client.flush(name)
    # Establish stable PK-ready inputs (PK index or Sort Compaction replacement)
    # before testing manual migration, without disabling production compaction.
    persistent = wait_for_compaction_eligible_segments(
        client._get_connection(),
        name,
        minimum_segment_count=1,
        expected_rows=100,
        timeout=60,
        context=client._generate_call_context(),
    )
    expected_segments = {item.segment_id for item in persistent}
    client.load_collection(name)
    deadline = time.monotonic() + 60
    while True:
        info = client.list_loaded_segments(name)
        if {item.segment_id for item in info} == expected_segments:
            break
        assert time.monotonic() < deadline, info
        time.sleep(0.2)
    replica = client.describe_replica(name)[0]
    leaders = {shard.shard_leader for shard in replica.shards}
    qns = set(replica.group_nodes) - leaders
    if len(qns) < 2:
        pytest.skip("manual balance requires two QueryNodes in one replica")
    info = client.list_loaded_segments(name)
    segment = next(item for item in info if qns.intersection(item.node_ids))
    source = min(qns.intersection(segment.node_ids))
    destination = min(qns - {source})
    stop = threading.Event()
    started = threading.Event()
    failures = []
    reads = []

    def query_until_done():
        try:
            while not stop.is_set():
                rows = client.query(name, filter="id >= 0", output_fields=["id"], timeout=30)
                assert {row["id"] for row in rows} == set(range(100))
                reads.append(len(rows))
                started.set()
        except BaseException as error:
            failures.append(error)
            started.set()

    reader = threading.Thread(target=query_until_done)
    reader.start()
    try:
        assert started.wait(30)
        client._get_connection().load_balance(
            name, source, [destination], [segment.segment_id], timeout=60, context=client._generate_call_context()
        )
        # The RPC itself is the barrier; do not add an eventual-placement wait.
        after = client.list_loaded_segments(name)
        assert any(item.segment_id == segment.segment_id and destination in item.node_ids for item in after)
        assert not any(item.segment_id == segment.segment_id and source in item.node_ids for item in after)
        assert len(client.query(name, filter="id >= 0", output_fields=["id"], timeout=30)) == 100
    finally:
        stop.set()
        reader.join(35)
    assert not reader.is_alive()
    assert not failures, failures
    assert reads


# Two replicas require a cluster with enough StreamingNodes and QueryNodes.
@pytest.mark.tags("ClusterOnly")
def test_queryview_replicas_empty_collection_release_reload(management_collection):
    client, name = management_collection
    client.load_collection(name, replica_number=2)
    before = client.describe_replica(name)
    assert len(before) == 2
    assert all(len(replica.shards) == 2 for replica in before)
    qns = [set(replica.group_nodes) - {shard.shard_leader for shard in replica.shards} for replica in before]
    assert all(qns)
    assert qns[0].isdisjoint(qns[1])
    client.release_collection(name)
    assert not client.describe_replica(name)
    client.load_collection(name, replica_number=1)
    after = client.describe_replica(name)
    assert len(after) == 1
    assert len(after[0].shards) == 2
    assert after[0].id not in {replica.id for replica in before}
