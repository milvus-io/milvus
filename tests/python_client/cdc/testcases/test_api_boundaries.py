"""Explicit unsupported-RPC and snapshot replication contracts."""

import grpc
import pytest
from common.common_type import CaseLabel
from google.protobuf.message_factory import GetMessageClass
from pymilvus import MilvusException
from pymilvus.grpc_gen import milvus_pb2

from .contract_helpers import logical_index, rpc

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
    def test_replicated_snapshot_with_primary_pin(self, cdc_contract):
        c = cdc_contract
        name = c.collection()
        c.upstream.insert(name, c.data())
        c.upstream.flush(name)
        c.assert_rows(name, c.data())
        snapshot = c.name("snapshot_sync")
        c.request.addfinalizer(lambda: c.upstream.drop_snapshot(snapshot, name))
        c.upstream.create_snapshot(snapshot, name, description="CDC snapshot", timeout=c.timeout)
        assert snapshot in c.upstream.list_snapshots(name)
        assert c.upstream.describe_snapshot(snapshot, name).description == "CDC snapshot"
        c.control_barrier()

        def replicated():
            assert snapshot in c.downstream.list_snapshots(name)
            assert c.downstream.describe_snapshot(snapshot, name).description == "CDC snapshot"

        c.wait(replicated, "secondary snapshot metadata")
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

        def removed():
            assert snapshot not in c.downstream.list_snapshots(name)

        c.wait(removed, "replicated snapshot drop")
        c.upstream.insert(name, c.data(10))
        c.assert_rows(name, c.data() + c.data(10))

    def test_snapshot_restore_replicates_destination(self, cdc_contract):
        """The same recipe creates independent restored collections on the two clusters."""
        c = cdc_contract
        name = c.collection()
        c.upstream.insert(name, c.data())
        c.upstream.flush(name)
        c.assert_rows(name, c.data())
        snapshot = c.name("snapshot_restore")
        c.request.addfinalizer(lambda: c.upstream.drop_snapshot(snapshot, name))
        c.upstream.create_snapshot(snapshot, name, timeout=c.timeout)
        target = c.name("restored")
        c.request.addfinalizer(lambda: c.upstream.drop_collection(target))
        job = c.upstream.restore_snapshot(snapshot, name, target, timeout=c.timeout)

        def completed():
            for client in (c.upstream, c.downstream):
                state = client.get_restore_snapshot_state(job, timeout=10)
                assert state.state == "RestoreSnapshotCompleted", state

        c.wait(completed, "restore completion on both clusters")
        for client in (c.upstream, c.downstream):
            jobs = client.list_restore_snapshot_jobs(collection_name=target)
            assert any(info.job_id == job for info in jobs)
            assert client.describe_collection(target)["fields"] == client.describe_collection(name)["fields"]
            assert logical_index(client.describe_index(target, "vector")) == logical_index(
                client.describe_index(name, "vector")
            )
        c.upstream.load_collection(target)
        c.assert_rows(target, c.data())

        c.upstream.insert(name, c.data(100))
        c.upstream.insert(target, c.data(200))
        c.assert_rows(name, c.data() + c.data(100))
        c.assert_rows(target, c.data() + c.data(200))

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
