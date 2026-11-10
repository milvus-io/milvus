"""Explicit unsupported-RPC boundaries and snapshot replication contracts."""

from concurrent.futures import ThreadPoolExecutor
from threading import Event

import grpc
import pytest
from common.common_type import CaseLabel
from google.protobuf.message_factory import GetMessageClass
from pymilvus import MilvusException
from pymilvus.grpc_gen import milvus_pb2

from .contract_helpers import assert_index_sync, assert_restore_identity, logical_index, rpc, snapshot_identity

pytestmark = pytest.mark.tags(CaseLabel.CDC, CaseLabel.L3)


class TestCDCUnsupportedAPI:
    @pytest.mark.parametrize("role", ["upstream", "downstream"])
    @pytest.mark.parametrize(
        "method",
        [
            "Prewarm",
            "DescribePrewarmTask",
            "CreateNamespace",
            "DescribeNamespace",
            "ListNamespaces",
            "DropNamespace",
            "HasNamespace",
            "GetNamespaceStats",
        ],
    )
    def test_unimplemented_rpc_has_no_side_effects(self, cdc_contract, role, method):
        c = cdc_contract
        name = c.collection()
        c.upstream.insert(name, c.data())
        c.assert_rows(name, c.data())
        descriptor = milvus_pb2.DESCRIPTOR.services_by_name["MilvusService"].methods_by_name[method]
        request = GetMessageClass(descriptor.input_type)()
        values = {
            "db_name": "default",
            "collection_name": name,
            "namespace_name": "canary",
            "namespace": "canary",
            "taskID": "1",
        }
        for key, value in values.items():
            if key in request.DESCRIPTOR.fields_by_name:
                setattr(request, key, value)
        client = getattr(c, role)
        with c.unchanged(name):
            with pytest.raises(grpc.RpcError) as error:
                getattr(client._get_connection()._stub, method)(request, timeout=10)
            assert error.value.code() == grpc.StatusCode.UNIMPLEMENTED
        # A transport outage must not be mistaken for an unsupported interface.
        c.upstream.insert(name, c.data(10))
        c.assert_rows(name, c.data() + c.data(10))

    def test_secondary_snapshot_creation_is_rejected(self, cdc_contract):
        c = cdc_contract
        name = c.collection()
        c.upstream.insert(name, c.data())
        c.assert_rows(name, c.data())
        snapshot = c.name("snapshot_denied")
        with c.unchanged(name):
            with pytest.raises(MilvusException, match="(?i)not primary|secondary"):
                c.downstream.create_snapshot(snapshot, name, timeout=15)
        assert snapshot not in c.downstream.list_snapshots(name)
        assert snapshot not in c.upstream.list_snapshots(name)


class TestCDCSnapshotBoundary:
    def test_snapshot_concurrent_writes_restore_the_same_cut(self, cdc_contract):
        """Different physical Flush layouts must preserve one replicated cut."""
        c = cdc_contract
        name = c.name("snapshot_cut")
        c.request.addfinalizer(lambda: c.upstream.drop_collection(name))
        # Two business shards also exercise the control copy sharing one WAL
        # with a business copy. Its ACK must progress while Flush is fenced.
        c.upstream.create_collection(name, schema=c.schema(), shards_num=2, consistency_level="Strong")
        indexes = c.upstream.prepare_index_params()
        indexes.add_index("vector", index_type="FLAT", metric_type="L2")
        c.upstream.create_index(name, indexes)
        c.upstream.load_collection(name)
        c.sync_schema(name)
        c.upstream.insert(name, c.data(0, 256))
        c.upstream.delete(name, ids=list(range(16)))
        c.assert_rows(name, c.data(16, 240))
        # Flush is local on either replication role. Seal the replica's prefix
        # while the primary keeps it growing, before the concurrent writes.
        c.downstream.flush(name)
        started = Event()

        def write_suffix():
            for batch in range(16):
                c.upstream.insert(name, c.data(1000 + batch * 64, 64))
                started.set()
                if batch == 4:
                    c.upstream.delete(name, ids=[31])

        snapshot = c.name("concurrent_cut")
        c.request.addfinalizer(lambda: c.upstream.drop_snapshot(snapshot, name))
        with ThreadPoolExecutor(max_workers=1) as executor:
            writer = executor.submit(write_suffix)
            assert started.wait(c.timeout), "concurrent writer did not start"
            c.upstream.create_snapshot(snapshot, name, timeout=c.timeout)
            writer.result(timeout=c.timeout)
        # These effects are definitely after the cut and must not change it.
        c.upstream.insert(name, c.data(900000, 16))
        c.upstream.delete(name, ids=[200])
        c.upstream.flush(name)
        identity = snapshot_identity(c.upstream, snapshot, name)
        c.wait(lambda: self.assert_snapshot_identity(c, snapshot, name, identity), "captured snapshot identity")
        target = c.name("cut_restored")
        c.request.addfinalizer(lambda: c.upstream.drop_collection(target))
        job = c.upstream.restore_snapshot(snapshot, name, target, timeout=c.timeout)

        def completed():
            for client in (c.upstream, c.downstream):
                state = client.get_restore_snapshot_state(job)
                assert state.state == "RestoreSnapshotCompleted", state

        c.wait(completed, "both captured restores complete")
        assert_restore_identity(c.upstream, c.downstream, target)
        c.upstream.load_collection(target)
        fields = ["id", "value", "text"]
        restored = c.upstream.query(target, filter="id >= 0", output_fields=fields, limit=4096)
        expected = [{field: row[field] for field in fields} for row in restored]
        ids = {row["id"] for row in restored}
        assert set(range(16, 256)) - {31} <= ids
        assert not set(range(16)) & ids
        assert not set(range(900000, 900016)) & ids
        c.assert_rows(target, expected, fields)

    def test_snapshot_create_and_drop_replicate_with_stable_identity(self, cdc_contract):
        c = cdc_contract
        name = c.collection()
        c.upstream.insert(name, c.data())
        c.upstream.flush(name)
        c.assert_rows(name, c.data())
        snapshot = c.name("snapshot_replicated")
        c.request.addfinalizer(lambda: c.upstream.drop_snapshot(snapshot, name))
        c.upstream.create_snapshot(snapshot, name, description="CDC replicated snapshot", timeout=c.timeout)
        assert snapshot in c.upstream.list_snapshots(name)
        assert c.upstream.describe_snapshot(snapshot, name).description == "CDC replicated snapshot"
        first_identity = snapshot_identity(c.upstream, snapshot, name)
        c.wait(
            lambda: self.assert_snapshot_identity(c, snapshot, name, first_identity),
            "replicated snapshot identity",
        )
        pin = c.upstream.pin_snapshot_data(snapshot, name, ttl_seconds=600)
        try:
            with pytest.raises(MilvusException, match="(?i)pin"):
                c.upstream.drop_snapshot(snapshot, name)
            assert snapshot in c.upstream.list_snapshots(name)
        finally:
            c.upstream.unpin_snapshot_data(pin)
        c.upstream.drop_snapshot(snapshot, name)
        c.control_barrier()
        assert snapshot not in c.upstream.list_snapshots(name)
        assert snapshot not in c.downstream.list_snapshots(name)
        # A replicated drop permits the same name to be reused on both clusters.
        c.upstream.create_snapshot(snapshot, name, timeout=c.timeout)
        next_identity = snapshot_identity(c.upstream, snapshot, name)
        assert next_identity != first_identity
        c.wait(lambda: self.assert_snapshot_identity(c, snapshot, name, next_identity), "recreated snapshot identity")
        c.upstream.insert(name, c.data(10))
        c.assert_rows(name, c.data() + c.data(10))

    @staticmethod
    def assert_snapshot_identity(contract, snapshot, collection, expected):
        assert snapshot_identity(contract.downstream, snapshot, collection) == expected

    def test_restore_snapshot_replicates_data_ids_and_continued_dml(self, cdc_contract):
        """Both clusters restore historical rows before accepting subsequent DML."""
        c = cdc_contract
        name = c.collection()
        c.upstream.create_partition(name, "extra")
        c.upstream.insert(name, c.data())
        c.upstream.insert(name, c.data(10), partition_name="extra")
        c.upstream.delete(name, ids=[1])
        expected = [row for row in c.data() + c.data(10) if row["id"] != 1]
        c.assert_rows(name, expected)
        snapshot = c.name("snapshot_restore")
        c.request.addfinalizer(lambda: c.upstream.drop_snapshot(snapshot, name))
        c.upstream.create_snapshot(snapshot, name, timeout=c.timeout)
        target = c.name("restored")
        c.request.addfinalizer(lambda: c.upstream.drop_collection(target))
        job = c.upstream.restore_snapshot(snapshot, name, target, timeout=c.timeout)

        def completed():
            for client in (c.upstream, c.downstream):
                state = client.get_restore_snapshot_state(job)
                assert state.state == "RestoreSnapshotCompleted", state
                assert state.job_id == job

        c.wait(completed, "both restore jobs complete under the same ID")
        assert any(info.job_id == job for info in c.upstream.list_restore_snapshot_jobs(collection_name=target))
        c.sync_schema(target)
        assert_restore_identity(c.upstream, c.downstream, target)
        assert_index_sync(c.upstream, c.downstream, target, "vector", c.timeout)
        source_schema = c.upstream.describe_collection(name)
        restored_schema = c.upstream.describe_collection(target)
        assert restored_schema["fields"] == source_schema["fields"]
        assert logical_index(c.upstream.describe_index(target, "vector")) == logical_index(
            c.upstream.describe_index(name, "vector")
        )
        c.upstream.load_collection(target)
        c.assert_rows(target, expected)
        assert any(info.job_id == job for info in c.downstream.list_restore_snapshot_jobs(collection_name=target))

        new_rows = c.data(100)
        c.upstream.insert(target, new_rows)
        c.assert_rows(target, expected + new_rows)

        # Snapshot and restore a restored collection, including post-restore DML.
        chained_snapshot, chained_target = c.name("chained_snapshot"), c.name("chained_restore")
        c.request.addfinalizer(lambda: c.upstream.drop_snapshot(chained_snapshot, target))
        c.upstream.create_snapshot(chained_snapshot, target, timeout=c.timeout)
        c.request.addfinalizer(lambda: c.upstream.drop_collection(chained_target))
        chained_job = c.upstream.restore_snapshot(chained_snapshot, target, chained_target, timeout=c.timeout)

        def chained_completed():
            for client in (c.upstream, c.downstream):
                state = client.get_restore_snapshot_state(chained_job)
                assert state.state == "RestoreSnapshotCompleted", state

        c.wait(chained_completed, "chained restore completion")
        assert_restore_identity(c.upstream, c.downstream, chained_target)
        c.upstream.load_collection(chained_target)
        c.assert_rows(chained_target, expected + new_rows)

    def test_manifest_secondary_rejected_without_data_changes(self, cdc_contract):
        c = cdc_contract
        name = c.collection()
        c.upstream.insert(name, c.data())
        c.assert_rows(name, c.data())
        # The valid collection reaches the primary-only broadcast entrance before item apply.
        request = milvus_pb2.BatchUpdateManifestRequest(
            collection_name=name, items=[milvus_pb2.BatchUpdateManifestItem(segment_id=1, manifest_version=1)]
        )
        with c.unchanged(name):
            with pytest.raises(MilvusException, match="(?i)not primary|secondary"):
                rpc(c.downstream, "BatchUpdateManifest", request)
