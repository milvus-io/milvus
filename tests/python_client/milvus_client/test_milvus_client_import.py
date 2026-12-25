import os
import time
from copy import deepcopy
from uuid import uuid4

import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
import requests
from base.client_v2_base import TestMilvusClientV2Base
from common import common_func as cf
from common.common_type import CaseLabel, CheckTasks
from common.compaction_utils import is_schema_bump_enabled, wait_for_compaction_eligible_segments
from common.external_table_common import get_minio_config, new_minio_client
from minio import Minio
from minio.commonconfig import CopySource
from pymilvus import DataType
from pymilvus.bulk_writer import BulkFileType, LocalBulkWriter, bulk_import, get_import_progress


class TestMilvusClientImportIndependent(TestMilvusClientV2Base):
    @staticmethod
    def _import_url():
        return cf.param_info.param_uri or f"http://{cf.param_info.param_host}:{cf.param_info.param_port}"

    @staticmethod
    def _wait_for_state(url, job_id, expected_states, timeout=300):
        deadline = time.monotonic() + timeout
        last_data = None
        while time.monotonic() < deadline:
            response = get_import_progress(url=url, job_id=job_id, api_key=cf.param_info.param_token)
            payload = response.json()
            assert payload["code"] == 0, payload
            last_data = payload["data"]
            if last_data["state"] in expected_states:
                return last_data
            if last_data["state"] in {"Failed", "Completed"}:
                raise AssertionError(f"Import job {job_id} unexpectedly terminated: {last_data}")
            time.sleep(2)
        raise AssertionError(f"Import job {job_id} did not reach {expected_states}: {last_data}")

    @pytest.fixture
    def upload_import_file(self, minio_host, minio_bucket, tmp_path):
        storage_client = Minio(f"{minio_host}:9000", access_key="minioadmin", secret_key="minioadmin", secure=False)
        prefix = f"bulkinsert_data/{uuid4()}"
        objects = []

        def upload(file_path):
            object_name = f"{prefix}/{file_path.relative_to(tmp_path).as_posix()}"
            objects.append(object_name)
            storage_client.fput_object(minio_bucket, object_name, str(file_path))
            return object_name

        yield upload
        for object_name in objects:
            storage_client.remove_object(minio_bucket, object_name)

    def _import_and_wait(self, collection_name, files, options=None, expected_state="Completed", partition_name=""):
        response = bulk_import(
            url=self._import_url(),
            collection_name=collection_name,
            partition_name=partition_name,
            files=files,
            options=options or {},
            api_key=cf.param_info.param_token,
        ).json()
        assert response["code"] == 0, response
        return self._wait_for_state(self._import_url(), response["data"]["jobId"], {expected_state})

    def _assert_import_rows(self, client, collection_name, expected_rows):
        results = self.query(
            client,
            collection_name,
            filter="id >= 0",
            output_fields=list(expected_rows[0]),
            limit=len(expected_rows) + 1,
            check_task=CheckTasks.check_query_results,
            check_items={"exp_limit": len(expected_rows)},
        )[0]
        expected_by_id = {row["id"]: row for row in expected_rows}
        assert len(expected_by_id) == len(expected_rows)
        assert {row["id"] for row in results} == set(expected_by_id)
        for row in results:
            # These fixtures use exactly representable floats, so no rounding tolerance is needed.
            assert row == expected_by_id[row["id"]], {"actual": row, "expected": expected_by_id[row["id"]]}

    def _create_data_collection(self, client, collection_name, schema):
        index_params = self.prepare_index_params(client)[0]
        for field in schema.fields:
            if field.dtype == DataType.FLOAT_VECTOR:
                index_params.add_index(field_name=field.name, index_type="FLAT", metric_type="L2")
        self.create_collection(client, collection_name, schema=schema, index_params=index_params)

    @pytest.mark.tags(CaseLabel.L1)
    # All-null sparse inserts are tracked separately in milvus-io/milvus#54330.
    @pytest.mark.parametrize(
        "all_null, ingress",
        [
            pytest.param(False, "insert", id="mixed_values-insert"),
            pytest.param(False, "bulk_import", id="mixed_values-bulk_import"),
            pytest.param(True, "bulk_import", id="all_null-bulk_import"),
        ],
    )
    def test_bulk_writer_nullable_struct_and_sparse_match_insert(self, all_null, ingress, upload_import_file, tmp_path):
        """
        target: nullable StructArray and sparse-vector equivalence across insert and bulk import
        method: write explicit nulls, omitted fields, empty arrays and populated values through both paths
        expected: Parquet nulls and every queried value match the source, including after release/load
        """
        client = self._client()
        schema = self.create_schema(client, auto_id=False, enable_dynamic_field=False)[0]
        schema.add_field("id", DataType.INT64, is_primary=True)
        schema.add_field("vector", DataType.FLOAT_VECTOR, dim=4)
        struct = self.create_struct_field_schema(client)[0]
        struct.add_field("value", DataType.INT64)
        struct.add_field("embedding", DataType.FLOAT_VECTOR, dim=4)
        schema.add_field(
            "chunks", DataType.ARRAY, element_type=DataType.STRUCT, struct_schema=struct, max_capacity=2, nullable=True
        )
        schema.add_field("sparse", DataType.SPARSE_FLOAT_VECTOR, nullable=True)
        indexes = self.prepare_index_params(client)[0]
        indexes.add_index("vector", index_type="FLAT", metric_type="L2")
        indexes.add_index(
            "chunks[embedding]", index_type="HNSW", metric_type="MAX_SIM_COSINE", params={"M": 8, "efConstruction": 64}
        )
        indexes.add_index("sparse", index_type="SPARSE_INVERTED_INDEX", metric_type="IP")
        collection_name = cf.gen_unique_str(f"nullable_{ingress}")
        self.create_collection(client, collection_name, schema=schema, index_params=indexes)

        rows = [
            {"id": 0, "vector": [0.0, 0.25, 0.5, 1.0], "chunks": None, "sparse": None},
            {"id": 1, "vector": [1.0, 0.25, 0.5, 1.0]},
        ]
        if not all_null:
            rows.extend(
                [
                    {"id": 2, "vector": [2.0, 0.25, 0.5, 1.0], "chunks": [], "sparse": {1: 0.5}},
                    {
                        "id": 3,
                        "vector": [3.0, 0.25, 0.5, 1.0],
                        "chunks": [{"value": 7, "embedding": [1.0, 0.5, 0.25, 0.0]}],
                        "sparse": None,
                    },
                    {"id": 4, "vector": [4.0, 0.25, 0.5, 1.0], "chunks": None, "sparse": {3: 0.25}},
                    {
                        "id": 5,
                        "vector": [5.0, 0.25, 0.5, 1.0],
                        "chunks": [{"value": 11, "embedding": [0.0, 0.25, 0.5, 1.0]}],
                        "sparse": {2: 0.125},
                    },
                ]
            )
        # Freeze the source oracle before either SDK path can normalize its input.
        expected = [
            dict(deepcopy(row), chunks=deepcopy(row.get("chunks")), sparse=deepcopy(row.get("sparse"))) for row in rows
        ]
        if ingress == "insert":
            result = self.insert(client, collection_name, deepcopy(rows))[0]
            assert result["insert_count"] == len(rows), result
        else:
            with LocalBulkWriter(schema=schema, local_path=str(tmp_path), file_type=BulkFileType.PARQUET) as writer:
                for row in deepcopy(rows):
                    writer.append_row(row)
                writer.commit()
                assert len(writer.batch_files) == 1 and len(writer.batch_files[0]) == 1
                table = pq.read_table(writer.batch_files[0][0])
                for field_name in ("chunks", "sparse"):
                    assert table.column(field_name).null_count == sum(row[field_name] is None for row in expected)
                files = [[upload_import_file(tmp_path / writer.batch_files[0][0])]]
                progress = self._import_and_wait(collection_name, files)
                assert progress["importedRows"] == progress["totalRows"] == len(rows), progress
            self.refresh_load(client, collection_name)
        self._assert_import_rows(client, collection_name, expected)
        self.release_collection(client, collection_name)
        self.load_collection(client, collection_name)
        self._assert_import_rows(client, collection_name, expected)

    @pytest.mark.tags(CaseLabel.L2)
    @pytest.mark.parametrize("with_valid_group", [False, True], ids=["misnamed_group", "mixed_groups"])
    def test_import_numpy_rejects_group_without_matching_fields(self, with_valid_group, upload_import_file, tmp_path):
        """
        target: reject a NumPy group with no filenames matching required fields
        method: submit misnamed columns alone or alongside a correctly named group, then retry with correct names
        expected: the bad job fails without publishing rows, and the corrected job imports every row
        case: IV3-FN-21 SC-03/SC-12 (milvus-io/milvus#55150)
        """
        client = self._client()
        collection_name = cf.gen_collection_name_by_testcase_name()
        schema = self.create_schema(client, auto_id=False, enable_dynamic_field=False)[0]
        schema.add_field("id", DataType.INT64, is_primary=True)
        schema.add_field("vector", DataType.FLOAT_VECTOR, dim=8)
        self._create_data_collection(client, collection_name, schema)
        existing = [{"id": 100, "vector": [100.0] * 8}]
        self.insert(client, collection_name, existing)

        rows = [{"id": i, "vector": [float(i)] * 8} for i in range(1, 5)]
        columns = (
            ("id", "wrong_id", np.asarray([row["id"] for row in rows], dtype=np.int64)),
            ("vector", "wrong_vector", np.asarray([row["vector"] for row in rows], dtype=np.float32)),
        )
        bad_group, corrected_group = [], []
        for field, wrong_name, values in columns:
            bad_path = tmp_path / f"{wrong_name}.npy"
            corrected_path = tmp_path / f"{field}.npy"
            np.save(bad_path, values[:2], allow_pickle=False)
            np.save(corrected_path, values[:2], allow_pickle=False)
            bad_group.append(upload_import_file(bad_path))
            corrected_group.append(upload_import_file(corrected_path))

        extra_groups = []
        if with_valid_group:
            valid_dir = tmp_path / "valid"
            valid_dir.mkdir()
            valid_group = []
            for field, _, values in columns:
                path = valid_dir / f"{field}.npy"
                np.save(path, values[2:], allow_pickle=False)
                valid_group.append(upload_import_file(path))
            extra_groups.append(valid_group)

        failed = self._import_and_wait(collection_name, [*extra_groups, bad_group], expected_state="Failed")
        assert "no file for field:" in failed.get("reason", "").lower(), failed
        self.refresh_load(client, collection_name)
        self._assert_import_rows(client, collection_name, existing)

        imported = self._import_and_wait(collection_name, [*extra_groups, corrected_group])
        expected = rows if with_valid_group else rows[:2]
        assert imported["importedRows"] == imported["totalRows"] == len(expected), imported
        self.refresh_load(client, collection_name)
        self._assert_import_rows(client, collection_name, existing + expected)

    @pytest.mark.tags(CaseLabel.L2)
    @pytest.mark.parametrize(
        "invalid_input, expected_reason",
        [
            ("numpy_missing_vector", "no file for field: vector"),
            ("numpy_scalar_arrays", "expected shape"),
            ("numpy_wrong_dimension", "expected dim"),
            ("numpy_wrong_dtype", "expected element type"),
            ("parquet_missing_fields", "not in arrow schema"),
            ("parquet_wrong_type", "type mis-match"),
        ],
    )
    def test_import_validates_schema_before_zero_row_completion(
        self, invalid_input, expected_reason, upload_import_file, tmp_path
    ):
        """
        target: validate schema even if columnar metadata yields a zero row count
        method: submit invalid NumPy or Parquet input, then import a schema-compatible empty file set
        expected: invalid input fails for the schema error; valid empty input completes without adding rows
        case: IV3-FN-21 SC-12 (zero-row validation)
        """
        client = self._client()
        collection_name = cf.gen_collection_name_by_testcase_name()
        schema = self.create_schema(client, auto_id=False, enable_dynamic_field=False)[0]
        schema.add_field("id", DataType.INT64, is_primary=True)
        schema.add_field("vector", DataType.FLOAT_VECTOR, dim=8)
        self._create_data_collection(client, collection_name, schema)
        existing = [{"id": 100, "vector": [100.0] * 8}]
        self.insert(client, collection_name, existing)

        if invalid_input.startswith("parquet"):
            bad = tmp_path / "invalid.parquet"
            good = tmp_path / "empty.parquet"
            bad_schema = (
                pa.schema([("wrong_id", pa.int64()), ("wrong_vector", pa.list_(pa.float32()))])
                if invalid_input == "parquet_missing_fields"
                else pa.schema([("id", pa.string()), ("vector", pa.list_(pa.float32()))])
            )
            good_schema = pa.schema([("id", pa.int64()), ("vector", pa.list_(pa.float32()))])
            pq.write_table(pa.Table.from_pylist([], schema=bad_schema), bad, row_group_size=5)
            pq.write_table(pa.Table.from_pylist([], schema=good_schema), good, row_group_size=5)
            bad_group = [upload_import_file(bad)]
            valid_group = [upload_import_file(good)]
        else:
            bad_dir = tmp_path / "bad"
            bad_dir.mkdir()
            ids = np.empty(0, dtype=np.int64)
            vectors = np.empty((0, 8), dtype=np.float32)
            if invalid_input == "numpy_scalar_arrays":
                bad_ids = np.array(1, dtype=np.int64)
            elif invalid_input == "numpy_wrong_dtype":
                bad_ids = np.empty(0, dtype=np.float32)
            else:
                bad_ids = ids
            np.save(bad_dir / "id.npy", bad_ids, allow_pickle=False)
            bad_group = [upload_import_file(bad_dir / "id.npy")]
            if invalid_input != "numpy_missing_vector":
                if invalid_input == "numpy_scalar_arrays":
                    bad_vectors = np.array(1, dtype=np.float32)
                elif invalid_input == "numpy_wrong_dimension":
                    bad_vectors = np.empty((0, 7), dtype=np.float32)
                else:
                    bad_vectors = vectors
                np.save(bad_dir / "vector.npy", bad_vectors, allow_pickle=False)
                bad_group.append(upload_import_file(bad_dir / "vector.npy"))
            np.save(tmp_path / "id.npy", ids, allow_pickle=False)
            np.save(tmp_path / "vector.npy", vectors, allow_pickle=False)
            valid_group = [upload_import_file(tmp_path / "id.npy"), upload_import_file(tmp_path / "vector.npy")]

        failed = self._import_and_wait(collection_name, [bad_group], expected_state="Failed")
        assert expected_reason in failed.get("reason", "").lower(), failed
        self.refresh_load(client, collection_name)
        self._assert_import_rows(client, collection_name, existing)

        imported = self._import_and_wait(collection_name, [valid_group])
        assert imported["importedRows"] == imported["totalRows"] == 0, imported
        self.refresh_load(client, collection_name)
        self._assert_import_rows(client, collection_name, existing)

    @pytest.fixture
    def copy_import_binlogs(self, minio_host, minio_bucket):
        root_path = os.getenv("MILVUS_MINIO_ROOT_PATH", "files").strip("/")
        backup_prefix = f"bulkinsert_data/{uuid4()}/binlog_backup"
        copied_objects = []

        cfg = get_minio_config(minio_host, minio_bucket)
        cfg["access_key"] = os.getenv("MILVUS_MINIO_ACCESS_KEY", cfg["access_key"])
        cfg["secret_key"] = os.getenv("MILVUS_MINIO_SECRET_KEY", cfg["secret_key"])
        storage_client = new_minio_client(cfg)

        def copy_segments(collection_id, segments):
            # Use the same metadata API and column-group layout as milvus-backup.
            response = requests.post(
                f"{self._import_url()}/v2/vectordb/segments/describe",
                headers={"Authorization": f"Bearer {cf.param_info.param_token}"},
                json={
                    "dbName": "default",
                    "collectionID": collection_id,
                    "segmentIDs": [segment.segment_id for segment in segments],
                },
                timeout=30,
            )
            response.raise_for_status()
            payload = response.json()
            assert payload["code"] == 0, payload
            infos = payload["data"]["segmentInfos"]
            assert {info["segmentID"] for info in infos} == {segment.segment_id for segment in segments}, payload
            files = []
            for info in infos:
                assert info["insertLogs"] and not info["deltaLogs"], info
                source_prefix = f"{root_path}/insert_log/{collection_id}/{info['partitionID']}/{info['segmentID']}"
                # The public import API lists segments below a partition/group prefix.
                group_prefix = f"{backup_prefix}/{info['segmentID']}"
                destination_prefix = f"{group_prefix}/{info['segmentID']}"
                for field in info["insertLogs"]:
                    for log_id in field["logIDs"]:
                        suffix = f"{field['fieldID']}/{log_id}"
                        destination = f"{destination_prefix}/{suffix}"
                        copied_objects.append(destination)
                        storage_client.copy_object(
                            minio_bucket,
                            destination,
                            CopySource(minio_bucket, f"{source_prefix}/{suffix}"),
                        )
                files.append([f"{group_prefix}/"])
            return files

        yield copy_segments
        for object_name in copied_objects:
            storage_client.remove_object(minio_bucket, object_name)

    def _wait_for_flushed_segments(self, client, collection_name, row_count, timeout=120, *, require_sorted=False):
        return wait_for_compaction_eligible_segments(
            client._get_connection(),
            collection_name,
            minimum_segment_count=1,
            require_sorted=require_sorted,
            context=client._generate_call_context(),
            expected_rows=row_count,
            timeout=timeout,
        )

    @pytest.mark.tags(CaseLabel.L1)
    @pytest.mark.parametrize(
        "source_type, storage_version",
        [
            pytest.param("binlog", 2, id="storage-v2-binlog"),
            pytest.param("snapshot", 3, id="storage-v3-snapshot"),
        ],
    )
    def test_import_preserves_evolved_struct_array(self, request, source_type, storage_version, copy_import_binlogs):
        """
        target: restore a StructArray after adding nullable scalar and vector children and dropping a sibling
        method: import segments flushed on both sides of the add-field DDL from binlog or snapshot
        expected: each old element gains NULL, explicit values stay aligned, and the dropped child is omitted
        """
        client = self._client()
        source = cf.gen_collection_name_by_testcase_name()
        target = f"{source}_restored"
        schema = self.create_schema(client, auto_id=False, enable_dynamic_field=False)[0]
        schema.add_field("id", DataType.INT64, is_primary=True)
        schema.add_field("vector", DataType.FLOAT_VECTOR, dim=4)
        children = self.create_struct_field_schema(client)[0]
        children.add_field("value", DataType.INT64)
        children.add_field("label", DataType.VARCHAR, max_length=16)
        schema.add_field("clips", DataType.ARRAY, element_type=DataType.STRUCT, struct_schema=children, max_capacity=4)
        indexes = self.prepare_index_params(client)[0]
        indexes.add_index("vector", index_type="FLAT", metric_type="L2")
        for collection in (source, target):
            self.create_collection(
                client,
                collection,
                schema=schema,
                shards_num=1,
                properties={"collection.autocompaction.enabled": "false"},
            )
            self.create_index(client, collection, indexes)

        # Flush different element counts together, before either nullable column exists.
        self.insert(
            client,
            source,
            [
                {
                    "id": 1,
                    "vector": [1.0, 0.0, 0.0, 0.0],
                    "clips": [{"value": 10, "label": "A"}],
                },
                {
                    "id": 2,
                    "vector": [2.0, 0.0, 0.0, 0.0],
                    "clips": [{"value": 20, "label": "B"}, {"value": 30, "label": "C"}, {"value": 40, "label": "D"}],
                },
            ],
        )
        self.flush(client, source)
        # Sort compaction may replace the flushed segment even with collection auto-compaction off.
        old_segments = self._wait_for_flushed_segments(client, source, 2)
        assert len(old_segments) == 1, old_segments
        actual_version = old_segments[0].storage_version
        assert actual_version in (2, 3), old_segments
        if actual_version != storage_version:
            pytest.skip(f"{source_type} requires Storage V{storage_version}, got Storage V{actual_version}")
        # V3 schema bump can replace segments even with collection auto-compaction disabled.
        check_segment_ids = storage_version == 2 or not is_schema_bump_enabled()
        # Record strict ID baselines only after a pending sort can no longer replace the inputs.
        if check_segment_ids and not old_segments[0].is_sorted:
            old_segments = self._wait_for_flushed_segments(client, source, 2, require_sorted=True)
            assert len(old_segments) == 1 and old_segments[0].storage_version == storage_version, old_segments
        old_segment_id = old_segments[0].segment_id

        # Replay the DDL on the target so both collections retain the same physical field IDs.
        for collection in (source, target):
            self.add_collection_field(client, collection, "clips[score]", DataType.INT64, nullable=True)
            self.add_collection_field(
                client, collection, "clips[embedding]", DataType.FLOAT_VECTOR, dim=4, nullable=True
            )
        child_index = self.prepare_index_params(client)[0]
        child_index.add_index("clips[embedding]", index_type="FLAT", metric_type="L2")
        self.create_index(client, target, child_index)
        self.insert(
            client,
            source,
            [
                {
                    "id": 3,
                    "vector": [3.0, 0.0, 0.0, 0.0],
                    "clips": [
                        {"value": 50, "label": "E", "score": 7, "embedding": [1.0, 0.0, 0.0, 0.0]},
                        {"value": 60, "label": "F", "score": 8, "embedding": None},
                        {"value": 70, "label": "G", "score": None, "embedding": [0.0, 1.0, 0.0, 0.0]},
                    ],
                }
            ],
        )
        self.flush(client, source)
        before_drop = self._wait_for_flushed_segments(client, source, 3, require_sorted=check_segment_ids)
        input_segment_ids = {segment.segment_id for segment in before_drop}
        assert len(input_segment_ids) >= 2, before_drop
        # Adding nullable fields preserves the original ID. A delayed sort can replace an unsorted segment.
        if check_segment_ids or old_segments[0].is_sorted:
            assert old_segment_id in input_segment_ids, before_drop

        for collection in (source, target):
            self.drop_collection_field(client, collection, "clips[label]")
        segments = self._wait_for_flushed_segments(client, source, 3)
        # Dropping a field can rewrite each segment, but must preserve its row count in this fixture.
        assert sorted(s.num_rows for s in segments) == sorted(s.num_rows for s in before_drop)
        if check_segment_ids:
            assert {segment.segment_id for segment in segments} == input_segment_ids, segments
        assert {segment.storage_version for segment in segments} == {storage_version}, segments

        options = {"backup": "true"}
        if source_type == "binlog":
            collection_id = self.describe_collection(client, source)[0]["collection_id"]
            files = copy_import_binlogs(collection_id, segments)
            options["storage_version"] = str(storage_version)
        else:
            snapshot = f"{source}_snapshot"
            self.create_snapshot(client, snapshot, source)
            request.addfinalizer(lambda: self.drop_snapshot(client, snapshot, source))
            info = self.describe_snapshot(client, snapshot, source)[0]
            assert info.s3_location, info
            # Local-storage standalone returns an absolute filesystem path.
            if info.s3_location.startswith("/"):
                pytest.skip("Snapshot-source import requires object storage")
            files = [[info.s3_location]]
            options["source_type"] = "snapshot"

        progress = self._import_and_wait(target, files, options, partition_name="_default")
        assert progress["importedRows"] == progress["totalRows"] == 3, progress
        expected = [
            {
                "id": 1,
                "vector": [1.0, 0.0, 0.0, 0.0],
                "clips": [{"value": 10, "score": None, "embedding": None}],
            },
            {
                "id": 2,
                "vector": [2.0, 0.0, 0.0, 0.0],
                "clips": [
                    {"value": 20, "score": None, "embedding": None},
                    {"value": 30, "score": None, "embedding": None},
                    {"value": 40, "score": None, "embedding": None},
                ],
            },
            {
                "id": 3,
                "vector": [3.0, 0.0, 0.0, 0.0],
                "clips": [
                    {"value": 50, "score": 7, "embedding": [1.0, 0.0, 0.0, 0.0]},
                    {"value": 60, "score": 8, "embedding": None},
                    {"value": 70, "score": None, "embedding": [0.0, 1.0, 0.0, 0.0]},
                ],
            },
        ]
        self.load_collection(client, target)
        self._assert_import_rows(client, target, expected)
        self.release_collection(client, target)
        self.load_collection(client, target)
        self._assert_import_rows(client, target, expected)
