"""CDC contracts at object storage, external refresh and snapshot boundaries."""

import io
import json
import logging

import pytest
import requests
from common.common_type import CaseLabel
from common.external_table_common import build_external_source, build_external_spec, get_minio_config, new_minio_client
from common.minio_comm import file_resource_path
from pymilvus import DataType, MilvusException
from pymilvus.bulk_writer import bulk_import, get_import_progress
from pymilvus.client.types import LoadState
from pymilvus.grpc_gen import milvus_pb2

from .contract_helpers import (
    assert_index_sync,
    assert_restore_identity,
    logical_index,
    rows_equal,
    rpc,
    snapshot_identity,
)

pytestmark = pytest.mark.tags(CaseLabel.CDC, CaseLabel.L3)


@pytest.fixture
def storage(
    cdc_contract,
    import_2pc_minio_endpoint,
    import_2pc_minio_bucket,
    import_2pc_downstream_minio_endpoint,
    import_2pc_downstream_minio_bucket,
):
    c = cdc_contract
    configs = [
        get_minio_config(import_2pc_minio_endpoint, import_2pc_minio_bucket),
        get_minio_config(import_2pc_downstream_minio_endpoint, import_2pc_downstream_minio_bucket),
    ]
    prefix = file_resource_path(c.name("cdc_objects"))
    clients = [new_minio_client(config) for config in configs]

    def cleanup():
        for client, config in zip(clients, configs):
            for obj in client.list_objects(config["bucket"], prefix=prefix + "/", recursive=True):
                client.remove_object(config["bucket"], obj.object_name)

    c.request.addfinalizer(cleanup)
    return configs, clients, prefix


@pytest.fixture
def external_collection(cdc_contract, storage):
    """Create a replicated external schema and an uploader for primary-only refreshes."""
    import pyarrow as pa
    import pyarrow.parquet as pq

    c = cdc_contract
    configs, stores, prefix = storage
    config, store = configs[0], stores[0]

    def upload(start):
        rows = [{"id": i, "vector": [float(i), 1.0, 0.0, 0.0], "value": i * 10} for i in range(start, start + 4)]
        table = pa.Table.from_pylist(
            rows,
            schema=pa.schema([("id", pa.int64()), ("vector", pa.list_(pa.float32(), 4)), ("value", pa.int64())]),
        )
        output = io.BytesIO()
        pq.write_table(table, output)
        payload = output.getvalue()
        store.put_object(config["bucket"], f"{prefix}/data/{start}.parquet", io.BytesIO(payload), len(payload))
        return rows

    initial_rows = upload(0)
    name = c.name("external")
    c.request.addfinalizer(lambda: c.upstream.drop_collection(name))
    schema = c.upstream.create_schema(
        external_source=build_external_source(config, prefix + "/data"), external_spec=build_external_spec(config)
    )
    schema.add_field("id", DataType.INT64, external_field="id")
    schema.add_field("vector", DataType.FLOAT_VECTOR, dim=4, external_field="vector")
    schema.add_field("value", DataType.INT64, external_field="value")
    c.upstream.create_collection(name, schema=schema)
    c.sync_schema(name)
    return name, upload, initial_rows


class TestCDCStorageAPI:
    def test_file_resource_registration_and_removal_replicate(self, cdc_contract, storage):
        c = cdc_contract
        configs, stores, prefix = storage
        name = c.name("stopwords")
        path = prefix + "/stop_words.txt"
        for config, store in zip(configs, stores):
            payload = b"canary\n"
            store.put_object(config["bucket"], path, io.BytesIO(payload), len(payload))
        c.request.addfinalizer(lambda: c.upstream.remove_file_resource(name))

        def resources(target):
            return {resource.name: resource.path for resource in target.list_file_resources(timeout=10)}

        c.upstream.add_file_resource(name, path)
        # A control-channel barrier orders the resource callback before observation.
        c.control_barrier()
        assert resources(c.upstream)[name] == path
        assert resources(c.downstream)[name] == path
        c.upstream.remove_file_resource(name)
        c.control_barrier()
        assert name not in resources(c.upstream)
        assert name not in resources(c.downstream)

    def test_secondary_file_resource_mutations_rejected_without_changes(self, cdc_contract, storage):
        c = cdc_contract
        configs, stores, prefix = storage
        name, rejected = c.name("stopwords"), c.name("stopwords_denied")
        path = prefix + "/stop_words.txt"
        for config, store in zip(configs, stores):
            payload = b"canary\n"
            store.put_object(config["bucket"], path, io.BytesIO(payload), len(payload))
        for resource_name in (name, rejected):
            c.request.addfinalizer(lambda resource_name=resource_name: c.upstream.remove_file_resource(resource_name))
        c.upstream.add_file_resource(name, path)
        c.control_barrier()

        def state():
            return [
                {resource.name: resource.path for resource in client.list_file_resources(timeout=10)}
                for client in (c.upstream, c.downstream)
            ]

        before = state()
        assert before[0][name] == before[1][name]
        with pytest.raises(MilvusException, match="(?i)not primary|secondary"):
            c.downstream.add_file_resource(rejected, path, timeout=15)
        with pytest.raises(MilvusException, match="(?i)not primary|secondary"):
            c.downstream.remove_file_resource(name, timeout=15)
        c.control_barrier()
        assert state() == before
        canary = c.collection()
        c.upstream.insert(canary, c.data())
        c.assert_rows(canary, c.data())
        assert state() == before

    def test_external_refresh_data_stays_local_and_cdc_continues(self, cdc_contract, external_collection):
        """Refresh data stays local while unrelated collection writes keep replicating."""
        c = cdc_contract
        name, upload, rows = external_collection
        canary = c.collection()
        canary_rows = []
        for iteration in range(2):
            if iteration:
                c.upstream.release_collection(name)
                rows += upload(iteration * 10)
            job = c.upstream.refresh_external_collection(name)

            def complete():
                info = c.upstream.get_refresh_external_collection_progress(job)
                assert info.state == "RefreshCompleted", info

            c.wait(complete, "external refresh completion")
            assert any(info.job_id == job for info in c.upstream.list_refresh_external_collection_jobs(name))
            if not iteration:
                index = c.upstream.prepare_index_params()
                index.add_index("vector", index_type="FLAT", metric_type="L2")
                c.upstream.create_index(name, index)
            assert_index_sync(c.upstream, c.downstream, name, "vector", c.timeout)
            c.upstream.load_collection(name)
            c.control_barrier()
            c.wait(lambda: rows_equal(c.upstream, name, rows), "primary refreshed rows")
            c.wait(
                lambda: rows_equal(c.downstream, name, [], ["id", "vector", "value"]),
                "secondary external collection remains empty",
            )
            assert not c.downstream.list_refresh_external_collection_jobs(name, timeout=10)

            # External collections reject DML, so use an ordinary collection as the control.
            new_rows = c.data(iteration * 10)
            c.upstream.insert(canary, new_rows)
            canary_rows += new_rows
            c.assert_rows(canary, canary_rows)
            rows_equal(c.upstream, name, rows)
            rows_equal(c.downstream, name, [], ["id", "vector", "value"])
            assert not c.downstream.list_refresh_external_collection_jobs(name, timeout=10)

    def test_secondary_external_refresh_rejected_without_changes(self, cdc_contract, external_collection):
        c = cdc_contract
        name, _, _ = external_collection
        index = c.upstream.prepare_index_params()
        index.add_index("vector", index_type="FLAT", metric_type="L2")
        c.upstream.create_index(name, index)
        c.upstream.load_collection(name)
        c.assert_rows(name, [], ["id", "vector", "value"])

        def loaded():
            for client in (c.upstream, c.downstream):
                assert client.get_load_state(name, timeout=10)["state"] == LoadState.Loaded

        c.wait(loaded, "both external collections loaded before the rejection baseline")

        def state(client):
            return {
                "schema": client.describe_collection(name),
                "indexes": {idx: client.describe_index(name, idx) for idx in client.list_indexes(name)},
                "partitions": client.list_partitions(name),
                "load": client.get_load_state(name),
                "rows": client.query(name, filter="id >= 0", output_fields=["id", "vector", "value"], timeout=10),
                "jobs": [(job.job_id, job.state) for job in client.list_refresh_external_collection_jobs(name)],
            }

        before = [state(client) for client in (c.upstream, c.downstream)]
        with pytest.raises(MilvusException, match="(?i)not primary|secondary"):
            c.downstream.refresh_external_collection(name, timeout=15)
        c.control_barrier()
        assert [state(client) for client in (c.upstream, c.downstream)] == before
        canary = c.collection()
        c.upstream.insert(canary, c.data())
        c.assert_rows(canary, c.data())
        assert [state(client) for client in (c.upstream, c.downstream)] == before

    def test_snapshot_export_and_external_restore_replicate_data(self, cdc_contract, storage):
        c = cdc_contract
        configs, _, prefix = storage
        name = c.collection()
        c.upstream.insert(name, c.data())
        c.upstream.flush(name)
        c.assert_rows(name, c.data())
        snapshot = c.name("export")
        c.request.addfinalizer(lambda: c.upstream.drop_snapshot(snapshot, name))
        c.upstream.create_snapshot(snapshot, name, timeout=c.timeout)
        exported = rpc(
            c.upstream,
            "ExportSnapshot",
            milvus_pb2.ExportSnapshotRequest(
                name=snapshot,
                collection_name=name,
                target_s3_path=f"s3://{configs[0]['bucket']}/{prefix}/export",
            ),
            timeout=c.timeout,
        )
        completed = []

        def complete():
            info = rpc(
                c.upstream, "GetExportSnapshotState", milvus_pb2.GetExportSnapshotStateRequest(job_id=exported.job_id)
            ).info
            assert milvus_pb2.ExportSnapshotState.Name(info.state) == "ExportSnapshotCompleted", info
            completed[:] = [info]

        c.wait(complete, "snapshot export")
        assert completed[0].snapshot_metadata_uri
        c.control_barrier()
        assert snapshot_identity(c.upstream, snapshot, name) == snapshot_identity(c.downstream, snapshot, name)
        restored = c.name("external_restore")
        c.request.addfinalizer(lambda: c.upstream.drop_collection(restored))
        response = rpc(
            c.upstream,
            "RestoreExternalSnapshot",
            milvus_pb2.RestoreExternalSnapshotRequest(
                target_collection_name=restored,
                snapshot_metadata_uri=completed[0].snapshot_metadata_uri,
            ),
            timeout=c.timeout,
        )

        def restored_complete():
            for client in (c.upstream, c.downstream):
                info = client.get_restore_snapshot_state(response.job_id)
                assert info.state == "RestoreSnapshotCompleted", info
                assert info.job_id == response.job_id

        c.wait(restored_complete, "external snapshot restore")
        c.sync_schema(restored)
        assert_restore_identity(c.upstream, c.downstream, restored)
        assert_index_sync(c.upstream, c.downstream, restored, "vector", c.timeout)
        source = c.upstream.describe_collection(name)
        target = c.upstream.describe_collection(restored)
        assert target["fields"] == source["fields"]
        assert logical_index(c.upstream.describe_index(restored, "vector")) == logical_index(
            c.upstream.describe_index(name, "vector")
        )
        c.upstream.load_collection(restored)
        c.control_barrier()
        c.assert_rows(restored, c.data())
        for client in (c.upstream, c.downstream):
            assert any(
                info.job_id == response.job_id
                for info in client.list_restore_snapshot_jobs(collection_name=restored, timeout=10)
            )
        new_rows = c.data(100)
        c.upstream.insert(restored, new_rows)
        c.assert_rows(restored, c.data() + new_rows)


class TestCDCSnapshotShardOrder:
    @pytest.mark.parametrize("preceding", ["import", "truncate", "drop_partition"])
    def test_snapshot_after_shard_mutation(self, cdc_contract, storage, preceding, upstream_rest_uri, upstream_token):
        """A later shard cut includes prior commits and excludes prior retirements."""
        c = cdc_contract
        name = c.name("shard_cut")
        c.request.addfinalizer(lambda: c.upstream.drop_collection(name))
        c.upstream.create_collection(name, schema=c.schema(), shards_num=2, consistency_level="Strong")
        indexes = c.upstream.prepare_index_params()
        indexes.add_index("vector", index_type="FLAT", metric_type="L2")
        c.upstream.create_index(name, indexes)
        rows = c.data(0, 128)
        expected = rows
        if preceding == "import":
            configs, stores, prefix = storage
            path = prefix + "/rows.json"
            payload = json.dumps(rows).encode()
            for config, store in zip(configs, stores):
                store.put_object(config["bucket"], path, io.BytesIO(payload), len(payload))
            response = bulk_import(
                url=upstream_rest_uri,
                api_key=upstream_token,
                collection_name=name,
                files=[[path]],
                options={"auto_commit": "false"},
                timeout=30,
            ).json()
            assert response["code"] == 0, response
            job = str(response["data"]["jobId"])

            def state_is(expected_state):
                progress = get_import_progress(
                    url=upstream_rest_uri,
                    api_key=upstream_token,
                    job_id=job,
                    timeout=10,
                ).json()
                logging.info("snapshot import job=%s progress=%s", job, progress)
                assert progress["code"] == 0, progress
                assert progress["data"]["state"] == expected_state, progress

            c.wait(lambda: state_is("Uncommitted"), "source import preparation")
            committed = requests.post(
                upstream_rest_uri + "/v2/vectordb/jobs/import/commit",
                headers={"Authorization": f"Bearer {upstream_token}"},
                json={"jobId": job},
                timeout=c.timeout,
            ).json()
            assert committed["code"] == 0, committed
            c.wait(lambda: state_is("Completed"), "source import completion")
        else:
            if preceding == "drop_partition":
                c.upstream.create_partition(name, "removed")
                c.upstream.insert(name, c.data(1000, 128), partition_name="removed")
            c.upstream.insert(name, rows)
            c.upstream.flush(name)
            if preceding == "truncate":
                c.upstream.truncate_collection(name, timeout=c.timeout)
                expected = []
            else:
                c.upstream.drop_partition(name, "removed", timeout=c.timeout)

        # Do not wait for replica completion before issuing the following cut.
        snap = c.name("after_" + preceding)
        c.request.addfinalizer(lambda: c.upstream.drop_snapshot(snap, name))
        c.upstream.create_snapshot(snap, name, timeout=c.timeout)
        identity = snapshot_identity(c.upstream, snap, name)

        def matching_identity():
            assert snapshot_identity(c.downstream, snap, name) == identity

        c.wait(matching_identity, "replicated snapshot identity")
        c.upstream.load_collection(name)
        c.assert_rows(name, expected)
        if preceding == "import":
            info = rpc(c.upstream, "GetQuerySegmentInfo", milvus_pb2.GetQuerySegmentInfoRequest(collectionName=name))
            assert len(info.infos) >= 2, info
            assert int(c.upstream.get_collection_stats(name)["row_count"]) == len(rows)
            logging.info("import visible: collection=%s rows=%d segments=%d", name, len(rows), len(info.infos))
            hits = c.upstream.search(name, data=[rows[0]["vector"]], limit=1)
            assert hits[0][0]["id"] == 0 and abs(hits[0][0]["distance"]) < 1e-6, hits
            logging.info("import search top1=%s", hits[0][0])
        # Later writes must not leak into either frozen snapshot.
        c.upstream.insert(name, c.data(9000))
        target = c.name("restored_" + preceding)
        c.request.addfinalizer(lambda: c.upstream.drop_collection(target))
        restore = c.upstream.restore_snapshot(snap, name, target, timeout=c.timeout)

        def completed():
            for client in (c.upstream, c.downstream):
                state = client.get_restore_snapshot_state(restore)
                assert state.state == "RestoreSnapshotCompleted", state

        c.wait(completed, "both restores complete")
        logging.info(
            "snapshot cut verified: operation=%s identity=%s restore_job=%s target=%s",
            preceding,
            identity,
            restore,
            target,
        )
        assert_restore_identity(c.upstream, c.downstream, target)
        c.upstream.load_collection(target)
        c.assert_rows(target, expected)
        if preceding == "drop_partition":
            for client in (c.upstream, c.downstream):
                assert "removed" not in client.list_partitions(target)
