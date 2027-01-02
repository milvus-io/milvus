import io
import json
import math
import re
import time
from urllib.parse import unquote, urlsplit
from uuid import uuid4

import pytest
from base.testbase import TestBase
from utils.constant import CaseLabel
from utils.utils import gen_collection_name


class TestSnapshotOperations(TestBase):
    def setup_method(self):
        self._snapshots_to_cleanup = []
        self._export_prefixes_to_cleanup = []

    def teardown_method(self):
        try:
            for snapshot_payload in self._snapshots_to_cleanup:
                self.snapshot_client.snapshot_drop(snapshot_payload)
        finally:
            try:
                super().teardown_method()
            finally:
                # Export bundles outlive snapshots; remove only this test's unique prefixes.
                for item in self._export_prefixes_to_cleanup:
                    storage = self.storage_client
                    if isinstance(item, tuple):
                        bucket_name, prefix = item
                    else:
                        bucket_name, prefix = storage.bucket_name, item
                    for obj in storage.client.list_objects(bucket_name, prefix=prefix + "/", recursive=True):
                        storage.client.remove_object(bucket_name, obj.object_name)

    def _parse_snapshot_object_uri(self, uri, default_bucket=None):
        """Resolve (bucket, object_key) from a snapshot object URI or bare object key."""
        bucket = default_bucket or self.storage_client.bucket_name
        if "://" not in uri:
            return bucket, unquote(uri.lstrip("/"))
        parsed = urlsplit(uri)
        scheme = parsed.scheme.lower()
        path = unquote(parsed.path.lstrip("/"))
        if scheme in ("minio", "http", "https", "az", "azure") or ":" in parsed.netloc:
            assert "/" in path, f"Expected bucket and object key in URI {uri!r}"
            parsed_bucket, object_key = path.split("/", 1)
            return parsed_bucket, object_key
        return parsed.netloc or bucket, path

    def _flush_collection(self, collection_name, timeout=90):
        deadline = time.monotonic() + timeout
        rsp = None
        while time.monotonic() < deadline:
            rsp = self.collection_client.flush(collection_name)
            if rsp["code"] == 0:
                return
            assert rsp["code"] == 1807, rsp
            time.sleep(2)
        pytest.fail(f"collection flush timed out: {rsp}")

    def _assert_snapshot_rows(self, collection_name, expected_rows):
        rsp = self.collection_client.collection_load(collection_name=collection_name)
        assert rsp["code"] == 0, rsp
        deadline = time.monotonic() + 120
        while time.monotonic() < deadline:
            rsp = self.collection_client.collection_load_state(collection_name=collection_name)
            assert rsp["code"] == 0, rsp
            if rsp["data"]["loadState"] == "LoadStateLoaded":
                break
            time.sleep(1)
        else:
            pytest.fail(f"restored collection did not load: {rsp}")

        rsp = self.vector_client.vector_query(
            {
                "collectionName": collection_name,
                "filter": "",
                "outputFields": ["count(*)"],
                "consistencyLevel": "Strong",
            }
        )
        assert rsp["code"] == 0, rsp
        assert rsp["data"] == [{"count(*)": len(expected_rows)}], rsp
        rsp = self.vector_client.vector_query(
            {
                "collectionName": collection_name,
                "filter": "id >= 0",
                "outputFields": list(expected_rows[0]),
                "limit": len(expected_rows) + 1,
                "consistencyLevel": "Strong",
            }
        )
        assert rsp["code"] == 0, rsp
        # Exactly representable floats allow strict checks, including every vector component.
        assert sorted(rsp["data"], key=lambda row: row["id"]) == expected_rows, rsp
        # Vector IS NULL predicates are unsupported; row values and search check vector validity.
        for field in ("label", "score", "items"):
            rsp = self.vector_client.vector_query(
                {
                    "collectionName": collection_name,
                    "filter": f"{field} is null",
                    "outputFields": ["id"],
                    "limit": len(expected_rows) + 1,
                    "consistencyLevel": "Strong",
                }
            )
            assert rsp["code"] == 0, rsp
            assert sorted(row["id"] for row in rsp["data"]) == [
                row["id"] for row in expected_rows if row[field] is None
            ], rsp

        rsp = self.vector_client.vector_search(
            {
                "collectionName": collection_name,
                "data": [[1.0] * 8],
                "annsField": "optional_vector",
                "limit": len(expected_rows),
                "consistencyLevel": "Strong",
                "searchParams": {"metricType": "L2"},
            }
        )
        assert rsp["code"] == 0, rsp
        expected_ids = {row["id"] for row in expected_rows if row["optional_vector"] is not None}
        assert len(rsp["data"]) == len(expected_ids), rsp
        assert {hit["id"] for hit in rsp["data"]} == expected_ids, rsp

    @pytest.mark.tags(CaseLabel.L0)
    def test_snapshot_lifecycle_and_restore(self):
        """
        target: preserve snapshot data and schema through local and exported restore
        method: snapshot mixed nullable rows, export, drop the source, and restore the bundle
        expected: every field, default, NULL position, and searchable vector survives restore
        """
        source_collection = gen_collection_name(prefix="rest_snapshot_src")
        target_collection = gen_collection_name(prefix="rest_snapshot_dst")
        external_target_collection = gen_collection_name(prefix="rest_snapshot_external_dst")
        snapshot_name = f"rest_snapshot_{uuid4().hex}"
        snapshot_payload = {
            "collectionName": source_collection,
            "snapshotName": snapshot_name,
        }
        fields = [
            {"fieldName": "id", "dataType": "Int64", "isPrimary": True},
            {"fieldName": "vector", "dataType": "FloatVector", "elementTypeParams": {"dim": "8"}},
            {
                "fieldName": "optional_vector",
                "dataType": "FloatVector",
                "nullable": True,
                "elementTypeParams": {"dim": "8"},
            },
            {"fieldName": "label", "dataType": "VarChar", "nullable": True, "elementTypeParams": {"max_length": "64"}},
            {"fieldName": "score", "dataType": "Float", "nullable": True},
            {
                "fieldName": "items",
                "dataType": "Array",
                "elementDataType": "Int64",
                "nullable": True,
                "elementTypeParams": {"max_capacity": "8"},
            },
            {"fieldName": "status", "dataType": "Int64", "nullable": True, "defaultValue": 42},
        ]
        rsp = self.collection_client.collection_create(
            {
                "collectionName": source_collection,
                "schema": {"autoId": False, "enableDynamicField": False, "fields": fields},
                "indexParams": [
                    {"fieldName": field, "indexName": field, "indexType": "FLAT", "metricType": "L2"}
                    for field in ("vector", "optional_vector")
                ],
            }
        )
        assert rsp["code"] == 0, rsp
        rows = [
            {
                "id": i,
                "vector": [i / 8] * 8,
                "optional_vector": None if i % 3 == 0 else [i / 4] * 8,
                "label": None if i % 3 == 0 else ("" if i % 3 == 1 else f"row_{i}"),
                "score": None if i % 4 == 0 else i / 2,
                "items": None if i % 3 == 0 else ([] if i % 3 == 1 else [i, -i]),
                "status": None if i % 3 == 0 else (0 if i == 2 else i),
            }
            for i in range(16)
        ]
        for row in rows:
            if row["id"] % 3 == 1:
                del row["status"]
        expected_rows = [dict(row, status=42 if row.get("status") is None else row["status"]) for row in rows]
        # Separate flushes exercise multiple sealed batches with different NULL positions.
        for batch in (rows[:8], rows[8:]):
            rsp = self.vector_client.vector_insert({"collectionName": source_collection, "data": batch})
            assert rsp["code"] == 0, rsp
            assert rsp["data"]["insertCount"] == len(batch), rsp
            self._flush_collection(source_collection)
        self._assert_snapshot_rows(source_collection, expected_rows)
        rsp = self.collection_client.collection_describe(source_collection)
        assert rsp["code"] == 0, rsp
        source_fields = rsp["data"]["fields"]
        self.collection_client.name_list.append(("default", target_collection))
        self.collection_client.name_list.append(("default", external_target_collection))

        create_payload = {
            **snapshot_payload,
            "description": "RESTful v2 snapshot lifecycle coverage",
            "compactionProtectionSeconds": 60,
        }
        rsp = self.snapshot_client.snapshot_create(create_payload)
        assert rsp["code"] == 0, rsp
        self._snapshots_to_cleanup.append(snapshot_payload)

        rsp = self.snapshot_client.snapshot_list({"collectionName": source_collection})
        assert rsp["code"] == 0, rsp
        assert snapshot_name in rsp["data"], rsp

        rsp = self.snapshot_client.snapshot_describe(snapshot_payload)
        assert rsp["code"] == 0, rsp
        assert rsp["data"]["snapshotName"] == snapshot_name, rsp
        assert rsp["data"]["collectionName"] == source_collection, rsp
        assert rsp["data"]["description"] == create_payload["description"], rsp
        assert isinstance(rsp["data"]["partitionNames"], list), rsp
        create_ts = rsp["data"]["createTs"]
        assert isinstance(create_ts, (int, str)) and int(create_ts) > 0, rsp
        source_snapshot_uri = rsp["data"]["s3Location"]
        assert source_snapshot_uri, rsp

        export_prefix = f"snapshot_export_{uuid4().hex}"
        self._export_prefixes_to_cleanup.append(export_prefix)
        rsp = self.snapshot_client.snapshot_export(
            {
                **snapshot_payload,
                "targetS3Path": export_prefix,
            }
        )
        assert rsp["code"] == 0, rsp
        export_job_id = rsp["data"]["jobId"]
        assert isinstance(export_job_id, (int, str)) and int(export_job_id) > 0, rsp
        export_job_id = str(export_job_id)

        deadline = time.time() + 180
        while time.time() < deadline:
            rsp = self.snapshot_client.get_export_snapshot_state(export_job_id)
            assert rsp["code"] == 0, rsp
            state = rsp["data"]["state"]
            if state == "ExportSnapshotCompleted":
                break
            assert state != "ExportSnapshotFailed", rsp
            time.sleep(2)
        else:
            pytest.fail(f"snapshot export did not complete: {rsp}")

        assert str(rsp["data"]["jobId"]) == export_job_id, rsp
        assert rsp["data"]["snapshotName"] == snapshot_name, rsp
        assert rsp["data"]["collectionName"] == source_collection, rsp
        assert int(rsp["data"]["totalBytes"]) > 0, rsp
        snapshot_metadata_uri = rsp["data"]["snapshotMetadataURI"]
        assert snapshot_metadata_uri and snapshot_metadata_uri != source_snapshot_uri, rsp
        assert f"/{export_prefix}/" in snapshot_metadata_uri, rsp

        rsp = self.snapshot_client.snapshot_pin({**snapshot_payload, "ttlSeconds": 60})
        assert rsp["code"] == 0, rsp
        pin_id = rsp["data"]["pinId"]
        assert isinstance(pin_id, (int, str)) and int(pin_id) > 0, rsp

        rsp = self.snapshot_client.snapshot_unpin({"pinId": str(pin_id)})
        assert rsp["code"] == 0, rsp

        rsp = self.snapshot_client.snapshot_restore(
            {
                "snapshotName": snapshot_name,
                "sourceCollectionName": source_collection,
                "targetCollectionName": target_collection,
            }
        )
        assert rsp["code"] == 0, rsp
        job_id = rsp["data"]["jobId"]
        assert isinstance(job_id, (int, str)) and int(job_id) > 0, rsp
        job_id = str(job_id)

        deadline = time.time() + 180
        while time.time() < deadline:
            rsp = self.snapshot_client.get_restore_snapshot_state(job_id)
            assert rsp["code"] == 0, rsp
            state = rsp["data"]["state"]
            if state == "RestoreSnapshotCompleted":
                break
            assert state != "RestoreSnapshotFailed", rsp
            time.sleep(2)
        else:
            pytest.fail(f"snapshot restore did not complete: {rsp}")

        assert str(rsp["data"]["jobId"]) == job_id, rsp
        assert rsp["data"]["snapshotName"] == snapshot_name, rsp
        assert rsp["data"]["collectionName"] == target_collection, rsp

        rsp = self.snapshot_client.list_restore_snapshot_jobs({"collectionName": target_collection})
        assert rsp["code"] == 0, rsp
        matching_jobs = [record for record in rsp["data"]["records"] if str(record["jobId"]) == job_id]
        assert len(matching_jobs) == 1, rsp
        assert matching_jobs[0]["snapshotName"] == snapshot_name, rsp
        assert matching_jobs[0]["collectionName"] == target_collection, rsp
        assert matching_jobs[0]["state"] == "RestoreSnapshotCompleted", rsp

        rsp = self.collection_client.collection_has(collection_name=target_collection)
        assert rsp["code"] == 0 and rsp["data"]["has"], rsp

        self._assert_snapshot_rows(target_collection, expected_rows)
        rsp = self.collection_client.collection_describe(target_collection)
        assert rsp["code"] == 0, rsp
        assert rsp["data"]["fields"] == source_fields, rsp
        rsp = self.collection_client.collection_drop({"collectionName": target_collection})
        assert rsp["code"] == 0, rsp

        rsp = self.snapshot_client.snapshot_drop(snapshot_payload)
        assert rsp["code"] == 0, rsp
        self._snapshots_to_cleanup.remove(snapshot_payload)

        rsp = self.snapshot_client.snapshot_list({"collectionName": source_collection})
        assert rsp["code"] == 0, rsp
        assert snapshot_name not in rsp["data"], rsp

        rsp = self.collection_client.collection_drop({"collectionName": source_collection})
        assert rsp["code"] == 0, rsp
        rsp = self.collection_client.collection_has(collection_name=source_collection)
        assert rsp["code"] == 0 and not rsp["data"]["has"], rsp

        # Restore after removing both the source snapshot and its collection.
        rsp = self.snapshot_client.snapshot_restore_external(
            {
                "targetCollectionName": external_target_collection,
                "snapshotMetadataURI": snapshot_metadata_uri,
            }
        )
        assert rsp["code"] == 0, rsp
        external_restore_job_id = rsp["data"]["jobId"]
        assert isinstance(external_restore_job_id, (int, str)) and int(external_restore_job_id) > 0, rsp
        external_restore_job_id = str(external_restore_job_id)

        deadline = time.time() + 180
        while time.time() < deadline:
            rsp = self.snapshot_client.get_restore_snapshot_state(external_restore_job_id)
            assert rsp["code"] == 0, rsp
            state = rsp["data"]["state"]
            if state == "RestoreSnapshotCompleted":
                break
            assert state != "RestoreSnapshotFailed", rsp
            time.sleep(2)
        else:
            pytest.fail(f"external snapshot restore did not complete: {rsp}")

        assert str(rsp["data"]["jobId"]) == external_restore_job_id, rsp
        assert rsp["data"]["collectionName"] == external_target_collection, rsp

        rsp = self.collection_client.collection_has(collection_name=external_target_collection)
        assert rsp["code"] == 0 and rsp["data"]["has"], rsp

        self._assert_snapshot_rows(external_target_collection, expected_rows)
        rsp = self.collection_client.collection_describe(external_target_collection)
        assert rsp["code"] == 0, rsp
        assert rsp["data"]["fields"] == source_fields, rsp
        rsp = self.collection_client.collection_release(collection_name=external_target_collection)
        assert rsp["code"] == 0, rsp
        self._assert_snapshot_rows(external_target_collection, expected_rows)

    def _wait_export_terminal(self, export_job_id, timeout=180):
        deadline = time.time() + timeout
        rsp = None
        while time.time() < deadline:
            rsp = self.snapshot_client.get_export_snapshot_state(str(export_job_id))
            assert rsp["code"] == 0, rsp
            state = rsp["data"]["state"]
            if state in ("ExportSnapshotCompleted", "ExportSnapshotFailed"):
                return rsp
            time.sleep(2)
        pytest.fail(f"snapshot export job {export_job_id} did not reach terminal state: {rsp}")

    def _wait_restore_terminal(self, job_id, timeout=180):
        deadline = time.time() + timeout
        rsp = None
        while time.time() < deadline:
            rsp = self.snapshot_client.get_restore_snapshot_state(str(job_id))
            assert rsp["code"] == 0, rsp
            state = rsp["data"]["state"]
            if state in ("RestoreSnapshotCompleted", "RestoreSnapshotFailed"):
                return rsp
            time.sleep(2)
        pytest.fail(f"snapshot restore job {job_id} did not reach terminal state: {rsp}")

    def _wait_collection_loaded(self, collection_name, timeout=120):
        rsp = self.collection_client.collection_load(collection_name=collection_name)
        assert rsp["code"] == 0, rsp
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            rsp = self.collection_client.collection_load_state(collection_name=collection_name)
            assert rsp["code"] == 0, rsp
            if rsp["data"]["loadState"] == "LoadStateLoaded":
                return
            time.sleep(1)
        pytest.fail(f"collection {collection_name} did not reach LoadStateLoaded: {rsp}")

    def _wait_index_ready(self, collection_name, index_name, expected_indexed_rows=None, timeout=120):
        deadline = time.monotonic() + timeout
        last_rsp = None
        while time.monotonic() < deadline:
            last_rsp = self.index_client.index_describe(collection_name, index_name)
            if last_rsp["code"] == 0 and last_rsp.get("data"):
                info = last_rsp["data"][0]
                state = info.get("indexState")
                if state == "Failed":
                    pytest.fail(f"index {index_name} on {collection_name} failed to build: {last_rsp}")
                if state == "Finished":
                    pending_rows = int(info.get("pendingRows", 0))
                    if expected_indexed_rows is None:
                        if pending_rows == 0:
                            return info
                    else:
                        indexed_rows = int(info.get("indexedRows", -1))
                        total_rows = int(info.get("totalRows", -1))
                        if (
                            pending_rows == 0
                            and indexed_rows == expected_indexed_rows
                            and total_rows == expected_indexed_rows
                        ):
                            return info
            time.sleep(1)
        pytest.fail(
            f"index {index_name} on {collection_name} did not become ready within {timeout}s "
            f"(expected_indexed_rows={expected_indexed_rows}): {last_rsp}"
        )

    @staticmethod
    def _extract_json_index_definition(index_info, index_name):
        assert index_info.get("indexName") == index_name, index_info
        raw_params = index_info.get("indexParams") or []
        if isinstance(raw_params, dict):
            params = dict(raw_params)
        else:
            params = {pair["key"]: pair["value"] for pair in raw_params if isinstance(pair, dict) and "key" in pair}
        if "params" in params and isinstance(params["params"], str):
            try:
                nested = json.loads(params["params"])
                if isinstance(nested, dict):
                    params = {**nested, **params}
            except json.JSONDecodeError:
                pass
        definition = {
            "fieldName": index_info.get("fieldName"),
            "indexType": index_info.get("indexType"),
            "json_path": params.get("json_path"),
            "json_cast_type": params.get("json_cast_type"),
        }
        assert all(definition.values()), (
            f"Incomplete JSON index definition for {index_name}: {definition} ({index_info})"
        )
        return definition

    def _assert_exported_indexes(self, bucket, prefix, metadata_key, exported_objects):
        """Follow the self-contained bundle's explicit index paths and pinned native text stats."""
        import fastavro

        store = self.storage_client.client
        listed = set(exported_objects)

        def object_key(path):
            actual_bucket, key = self._parse_snapshot_object_uri(path, default_bucket=bucket)
            assert actual_bucket == bucket and key.startswith(prefix + "/") and ".." not in key.split("/"), path
            assert key in listed and store.stat_object(bucket, key).size > 0, f"Missing or empty export object: {key}"
            return key

        def read_object(path):
            response = store.get_object(bucket, object_key(path))
            try:
                return response.read()
            finally:
                response.close()
                response.release_conn()

        def read_manifest(path):
            records = list(fastavro.reader(io.BytesIO(read_object(path))))
            assert len(records) == 1, f"Expected one record in {path}, got {len(records)}"
            return records[0]

        metadata = json.loads(read_object(metadata_key))
        anchor = re.fullmatch(r"(.+)/snapshots/(\d+)/metadata/\d+\.json", metadata_key)
        assert anchor, metadata_key
        files_root, collection_id = f"{anchor[1]}/files", anchor[2]
        fields = {field["name"]: int(field.get("fieldID", 0)) for field in metadata["collection"]["schema"]["fields"]}
        definitions = {idx["index_name"]: int(idx["indexID"]) for idx in metadata["indexes"]}
        manifests = {}
        for item in metadata.get("storagev2_manifest_list") or []:
            seg_id = int(item["segment_id"])
            assert seg_id not in manifests, f"Duplicate storage manifest mapping for segment {seg_id}"
            manifests[seg_id] = json.loads(item["manifest"])
        expected = {"idx_vec": "vector", "idx_bm25": "sparse_bm25", "idx_meta_cat": "meta", "idx_meta_score": "meta"}
        verified = set()
        text_key = f"text_index.{fields['doc_text']}"
        for path in metadata["manifest_list"]:
            segment = read_manifest(path)
            if segment["segment_level"] == 1 or segment["num_of_rows"] <= 0:
                continue
            seg_id = segment["segment_id"]
            part_id = segment["partition_id"]
            storage_version = segment["storage_version"]
            assert storage_version in (2, 3), segment
            base = f"{files_root}/insert_log/{collection_id}/{part_id}/{seg_id}"
            if storage_version == 2:
                names = {entry["index_name"] for entry in segment.get("index_files") or []}
                assert set(expected) <= names, f"Missing explicit indexes on segment {seg_id}: {names}"
                field_id = fields["doc_text"]
                text_stats = {item["field_id"]: item["stats"] for item in segment.get("text_index_files") or []}
                stats = text_stats.get(field_id)
                assert stats and stats["field_id"] == field_id and stats["files"], (seg_id, field_id)
                assert stats["build_id"] > 0 and stats["version"] >= 0, stats
                build = f"{stats['build_id']}/{stats['version']}"
                directory = f"{files_root}/text_log/{build}/{collection_id}/{part_id}/{seg_id}/{field_id}"
                for raw in stats["files"]:
                    key = object_key(raw)
                    assert key.rsplit("/", 1)[0] == directory, key
            else:
                assert seg_id in manifests, f"Missing pinned manifest for segment {seg_id}"
                ref = manifests[seg_id]
                assert ref["base_path"] == base and ref["ver"] > 0, ref
                packed = read_manifest(f"{base}/_metadata/manifest-{ref['ver']}.avro")
                paths = packed.get("stats", {}).get(text_key, {}).get("paths")
                assert paths, f"Missing prebuilt {text_key} for exported segment {seg_id}"
                stats_root = f"{base}/_stats/"
                for raw in paths:
                    assert raw and "://" not in raw and not raw.startswith("/"), raw
                    key = raw if raw.startswith(stats_root) else stats_root + raw
                    assert key.startswith(stats_root + text_key + "/"), key
                    object_key(key)

            # Export writes resolved artifacts into the segment OCF, even for manifest-backed source indexes.
            for entry in segment["index_files"]:
                name = entry["index_name"]
                if name not in expected:
                    continue
                assert entry["segment_id"] == seg_id and entry["index_id"] == definitions[name], entry
                assert entry["field_id"] == fields[expected[name]], entry
                if not entry["index_file_paths"] and not entry["serialized_size"]:
                    continue
                assert entry["index_file_paths"] and entry["serialized_size"] > 0, entry
                assert entry["build_id"] > 0 and entry["index_version"] >= 0, entry
                build = f"{entry['build_id']}/{entry['index_version']}"
                assert storage_version == 3 or entry["index_store_path_version"] in (0, 1), entry
                directory = {
                    0: f"{files_root}/index_files/{build}/{part_id}/{seg_id}",
                    1: f"{files_root}/index_v1/{collection_id}/{part_id}/{seg_id}/{build}",
                    2: f"{base}/_index/{build}",
                }[entry["index_store_path_version"]]
                for raw in entry["index_file_paths"]:
                    key = object_key(raw)
                    assert key.rsplit("/", 1)[0] == directory, f"Expected {name} under {directory}, got {key}"
                verified.add(name)
        assert verified == set(expected), f"Missing exported physical indexes: {sorted(set(expected) - verified)}"

    @pytest.mark.tags(CaseLabel.L1)
    def test_snapshot_export_and_external_restore_text_and_json_indexes(self):
        """
        target: verify snapshot export and external restore rewrite Text Match, BM25, JSON Path, and JSON Flat indexes
        method: create collection with >1024 rows, enable_match VarChar + BM25, JSON Path (VARCHAR/DOUBLE),
                and JSON Flat (JSON) indexes -> snapshot -> export -> drop source -> external restore -> query
        expected: text_match and JSON path/flat filters on the externally restored collection return exact IDs
        """
        source_collection = gen_collection_name(prefix="rest_snap_idx_src")
        external_target_collection = gen_collection_name(prefix="rest_snap_idx_ext_dst")
        snapshot_name = f"rest_snap_idx_{uuid4().hex}"
        snapshot_payload = {"collectionName": source_collection, "snapshotName": snapshot_name}

        nb = 1200
        fields = [
            {"fieldName": "id", "dataType": "Int64", "isPrimary": True},
            {"fieldName": "vector", "dataType": "FloatVector", "elementTypeParams": {"dim": "8"}},
            {
                "fieldName": "doc_text",
                "dataType": "VarChar",
                "elementTypeParams": {
                    "max_length": "512",
                    "enable_analyzer": True,
                    "enable_match": True,
                },
            },
            {"fieldName": "sparse_bm25", "dataType": "SparseFloatVector"},
            {"fieldName": "meta", "dataType": "JSON", "elementTypeParams": {}},
        ]
        functions = [
            {
                "name": "doc_text_bm25",
                "type": "BM25",
                "inputFieldNames": ["doc_text"],
                "outputFieldNames": ["sparse_bm25"],
                "params": {},
            }
        ]
        index_params = [
            {
                "fieldName": "vector",
                "indexName": "idx_vec",
                "indexType": "IVF_FLAT",
                "metricType": "L2",
                "params": {"nlist": 32},
            },
            {
                "fieldName": "sparse_bm25",
                "indexName": "idx_bm25",
                "indexType": "SPARSE_INVERTED_INDEX",
                "metricType": "BM25",
            },
            {
                "fieldName": "meta",
                "indexName": "idx_meta_cat",
                "indexType": "INVERTED",
                "params": {"json_cast_type": "VARCHAR", "json_path": 'meta["category"]'},
            },
            {
                "fieldName": "meta",
                "indexName": "idx_meta_score",
                "indexType": "INVERTED",
                "params": {"json_cast_type": "DOUBLE", "json_path": 'meta["score"]'},
            },
            {
                "fieldName": "meta",
                "indexName": "idx_meta_nested",
                "indexType": "INVERTED",
                "params": {"json_cast_type": "JSON", "json_path": 'meta["nested"]'},
            },
        ]
        rsp = self.collection_client.collection_create(
            {
                "collectionName": source_collection,
                "schema": {
                    "autoId": False,
                    "enableDynamicField": False,
                    "fields": fields,
                    "functions": functions,
                },
                "indexParams": index_params,
            }
        )
        assert rsp["code"] == 0, rsp
        self.collection_client.name_list.append(("default", external_target_collection))

        categories = ["alpha", "beta", "gamma", "delta"]
        rows = [
            {
                "id": i,
                "vector": [float((i % 16) + d) / 16.0 for d in range(8)],
                "doc_text": f"entry {i} {'exporttextneedle' if i % 40 == 5 else f'topic{i % 20}'}",
                "meta": {
                    "category": categories[i % len(categories)],
                    "score": float(i % 100),
                    "nested": {"tag": "exportflatneedle" if i % 50 == 9 else f"tag{i % 8}"},
                },
            }
            for i in range(nb)
        ]
        for start in range(0, nb, 400):
            batch = rows[start : start + 400]
            rsp = self.vector_client.vector_insert({"collectionName": source_collection, "data": batch})
            assert rsp["code"] == 0, rsp
        self._flush_collection(source_collection)

        # Wait for all indexes to finish building before snapshotting so index files are exported.
        # Physical indexes must report indexedRows == nb; JSON Flat (idx_meta_nested) is logical-only.
        json_index_names = ("idx_meta_cat", "idx_meta_score", "idx_meta_nested")
        source_json_index_defs = {}
        for idx_name, expected_rows in (
            ("idx_vec", nb),
            ("idx_bm25", nb),
            ("idx_meta_cat", nb),
            ("idx_meta_score", nb),
            ("idx_meta_nested", None),
        ):
            info = self._wait_index_ready(source_collection, idx_name, expected_indexed_rows=expected_rows)
            if idx_name in json_index_names:
                source_json_index_defs[idx_name] = self._extract_json_index_definition(info, idx_name)

        rsp = self.snapshot_client.snapshot_create(snapshot_payload)
        assert rsp["code"] == 0, rsp
        self._snapshots_to_cleanup.append(snapshot_payload)

        export_prefix = f"snapshot_export_idx_{uuid4().hex}"
        self._export_prefixes_to_cleanup.append(export_prefix)
        rsp = self.snapshot_client.snapshot_export({**snapshot_payload, "targetS3Path": export_prefix})
        assert rsp["code"] == 0, rsp
        export_rsp = self._wait_export_terminal(rsp["data"]["jobId"])
        assert export_rsp["data"]["state"] == "ExportSnapshotCompleted", export_rsp
        snapshot_metadata_uri = export_rsp["data"]["snapshotMetadataURI"]

        storage = self.storage_client
        export_bucket, metadata_key = self._parse_snapshot_object_uri(snapshot_metadata_uri)
        assert metadata_key.startswith(export_prefix + "/"), (
            f"Expected metadata key {metadata_key!r} under {export_prefix}/ (URI={snapshot_metadata_uri!r})"
        )
        export_cleanup_entry = (export_bucket, export_prefix)
        self._export_prefixes_to_cleanup.remove(export_prefix)
        self._export_prefixes_to_cleanup.append(export_cleanup_entry)

        # Drop both source snapshot and collection before external restore.
        # ExportSnapshotManager unpins asynchronously after marking ExportSnapshotCompleted (#56034),
        # so retry briefly on code 2601 (active pins exist).
        drop_deadline = time.time() + 20
        while True:
            rsp = self.snapshot_client.snapshot_drop(snapshot_payload)
            if rsp["code"] == 0:
                break
            if rsp["code"] == 2601 and time.time() < drop_deadline:
                time.sleep(1)
                continue
            assert rsp["code"] == 0, rsp
        self._snapshots_to_cleanup.remove(snapshot_payload)
        rsp = self.collection_client.collection_drop({"collectionName": source_collection})
        assert rsp["code"] == 0, rsp

        rsp = self.snapshot_client.snapshot_restore_external(
            {
                "targetCollectionName": external_target_collection,
                "snapshotMetadataURI": snapshot_metadata_uri,
            }
        )
        assert rsp["code"] == 0, rsp
        restore_rsp = self._wait_restore_terminal(rsp["data"]["jobId"])
        assert restore_rsp["data"]["state"] == "RestoreSnapshotCompleted", restore_rsp

        # Verify the export bundle exists under this test's unique prefix in the resolved bucket,
        # then remove it before first load to prove the restored collection does not depend on it.
        exported_objects = [
            obj.object_name
            for obj in storage.client.list_objects(export_bucket, prefix=export_prefix + "/", recursive=True)
        ]
        assert metadata_key in exported_objects, (
            f"Expected metadata key {metadata_key!r} in export listing under {export_bucket}/{export_prefix}/, "
            f"got {exported_objects}"
        )
        segment_data_objects = [
            name
            for name in exported_objects
            if "/insert_log/" in name and not name.endswith(".json") and not name.endswith(".avro")
        ]
        assert segment_data_objects, (
            f"Expected exported segment data objects under {export_bucket}/{export_prefix}/, got {exported_objects}"
        )
        self._assert_exported_indexes(export_bucket, export_prefix, metadata_key, exported_objects)
        for obj_name in exported_objects:
            storage.client.remove_object(export_bucket, obj_name)
        assert not list(storage.client.list_objects(export_bucket, prefix=export_prefix + "/", recursive=True)), (
            f"Expected export bundle under {export_bucket}/{export_prefix}/ to be deleted before first load"
        )
        self._export_prefixes_to_cleanup.remove(export_cleanup_entry)

        # Verify all restored JSON index definitions (including logical JSON Flat) before loading.
        list_rsp = self.index_client.index_list(collection_name=external_target_collection)
        assert list_rsp["code"] == 0, list_rsp
        restored_index_names = set(list_rsp.get("data") or [])
        for idx_name in json_index_names:
            assert idx_name in restored_index_names, (
                f"Expected JSON index {idx_name!r} in restored indexes {sorted(restored_index_names)}"
            )
            desc_rsp = self.index_client.index_describe(external_target_collection, idx_name)
            assert desc_rsp["code"] == 0 and len(desc_rsp.get("data") or []) == 1, desc_rsp
            restored_def = self._extract_json_index_definition(desc_rsp["data"][0], idx_name)
            assert restored_def == source_json_index_defs[idx_name], (
                f"Restored JSON index {idx_name!r} definition mismatch: "
                f"expected {source_json_index_defs[idx_name]}, got {restored_def}"
            )

        self._wait_collection_loaded(external_target_collection)

        expected_text_ids = {i for i in range(nb) if i % 40 == 5}
        rsp = self.vector_client.vector_query(
            {
                "collectionName": external_target_collection,
                "filter": 'TEXT_MATCH(doc_text, "exporttextneedle")',
                "outputFields": ["id"],
                "limit": 200,
                "consistencyLevel": "Strong",
            }
        )
        assert rsp["code"] == 0, rsp
        assert {row["id"] for row in rsp["data"]} == expected_text_ids, rsp

        rsp = self.vector_client.vector_search(
            {
                "collectionName": external_target_collection,
                "data": ["exporttextneedle"],
                "annsField": "sparse_bm25",
                "limit": 10,
                "outputFields": ["id"],
                "consistencyLevel": "Strong",
            }
        )
        assert rsp["code"] == 0, rsp
        bm25_hits = rsp["data"]
        assert len(bm25_hits) == 10, rsp
        bm25_ids = [hit["id"] for hit in bm25_hits]
        assert len(set(bm25_ids)) == 10, f"Expected 10 distinct BM25 hit IDs, got {rsp}"
        assert set(bm25_ids) <= expected_text_ids, rsp
        bm25_scores = [hit["distance"] for hit in bm25_hits]
        assert all(math.isfinite(score) and score > 0 for score in bm25_scores), (
            f"Expected finite positive BM25 scores, got {rsp}"
        )
        assert bm25_scores == sorted(bm25_scores, reverse=True), f"Expected non-increasing BM25 scores, got {rsp}"

        expected_path_ids = {i for i in range(nb) if categories[i % len(categories)] == "gamma" and (i % 100) >= 94}
        rsp = self.vector_client.vector_query(
            {
                "collectionName": external_target_collection,
                "filter": 'meta["category"] == "gamma" and meta["score"] >= 94',
                "outputFields": ["id"],
                "limit": 200,
                "consistencyLevel": "Strong",
            }
        )
        assert rsp["code"] == 0, rsp
        assert {row["id"] for row in rsp["data"]} == expected_path_ids, rsp

        expected_flat_ids = {i for i in range(nb) if i % 50 == 9}
        rsp = self.vector_client.vector_query(
            {
                "collectionName": external_target_collection,
                "filter": 'meta["nested"]["tag"] == "exportflatneedle"',
                "outputFields": ["id"],
                "limit": 200,
                "consistencyLevel": "Strong",
            }
        )
        assert rsp["code"] == 0, rsp
        assert {row["id"] for row in rsp["data"]} == expected_flat_ids, rsp

    @pytest.mark.tags(CaseLabel.L1)
    def test_snapshot_external_validation_and_missing_source(self):
        """
        target: verify external snapshot URI, endpoint, externalSpec validation, and missing-source error handling
        method: submit invalid path traversal, malformed externalSpec, conflicting credential modes, and
                non-existent snapshotMetadataURI requests to export and restore_external endpoints
        expected: invalid requests are cleanly rejected and missing external snapshot fails without leaking secrets
        """
        source_collection = gen_collection_name(prefix="rest_snap_val_src")
        target_collection = gen_collection_name(prefix="rest_snap_val_dst")
        snapshot_name = f"rest_snap_val_{uuid4().hex}"
        snapshot_payload = {"collectionName": source_collection, "snapshotName": snapshot_name}

        rsp = self.collection_client.collection_create(
            {
                "collectionName": source_collection,
                "schema": {
                    "autoId": False,
                    "enableDynamicField": False,
                    "fields": [
                        {"fieldName": "id", "dataType": "Int64", "isPrimary": True},
                        {"fieldName": "vector", "dataType": "FloatVector", "elementTypeParams": {"dim": "8"}},
                    ],
                },
                "indexParams": [
                    {"fieldName": "vector", "indexName": "vector", "indexType": "FLAT", "metricType": "L2"}
                ],
            }
        )
        assert rsp["code"] == 0, rsp
        rsp = self.vector_client.vector_insert(
            {"collectionName": source_collection, "data": [{"id": 1, "vector": [0.5] * 8}]}
        )
        assert rsp["code"] == 0, rsp
        self._flush_collection(source_collection)

        rsp = self.snapshot_client.snapshot_create(snapshot_payload)
        assert rsp["code"] == 0, rsp
        self._snapshots_to_cleanup.append(snapshot_payload)

        # 1. Path traversal in export targetS3Path must be rejected.
        rsp = self.snapshot_client.snapshot_export({**snapshot_payload, "targetS3Path": "exports/../../etc/passwd"})
        assert rsp["code"] != 0, f"Expected path traversal targetS3Path rejection, got {rsp}"
        assert "path traversal" in (rsp.get("message") or "").lower(), rsp

        # 2. Malformed JSON externalSpec must be rejected.
        rsp = self.snapshot_client.snapshot_export(
            {**snapshot_payload, "targetS3Path": "s3://bucket/export", "externalSpec": "{not-valid-json"}
        )
        assert rsp["code"] != 0, f"Expected malformed externalSpec rejection, got {rsp}"
        assert "invalid external spec json" in (rsp.get("message") or "").lower(), rsp

        # 3. Conflicting credential modes (use_iam=true with static access keys) must be rejected.
        conflicting_spec = json.dumps(
            {
                "extfs": {
                    "cloud_provider": "aws",
                    "region": "us-west-2",
                    "use_iam": "true",
                    "access_key_id": "AKIA_CONFLICT_SENTINEL",
                    "access_key_value": "SECRET_CONFLICT_SENTINEL",
                }
            }
        )
        rsp = self.snapshot_client.snapshot_export(
            {**snapshot_payload, "targetS3Path": "s3://bucket/export", "externalSpec": conflicting_spec}
        )
        assert rsp["code"] != 0, f"Expected conflicting credential mode rejection, got {rsp}"
        conflict_err = (rsp.get("message") or "").lower()
        assert "mutually exclusive" in conflict_err and "credential" in conflict_err, rsp
        conflict_serialized = json.dumps(rsp)
        assert "AKIA_CONFLICT_SENTINEL" not in conflict_serialized, rsp
        assert "SECRET_CONFLICT_SENTINEL" not in conflict_serialized, rsp

        # 3b. Unsupported extfs key (e.g. extfs.address) must be rejected synchronously without leaking credentials.
        unsupported_key_spec = json.dumps(
            {
                "extfs": {
                    "address": self.storage_client.endpoint,
                    "access_key_id": "AKIA_UNSUPPORTED_KEY_SENTINEL",
                    "access_key_value": "SECRET_UNSUPPORTED_KEY_SENTINEL",
                }
            }
        )
        rsp = self.snapshot_client.snapshot_export(
            {
                **snapshot_payload,
                "targetS3Path": f"s3://nonexistent-bucket-{uuid4().hex}/export_sync_reject",
                "externalSpec": unsupported_key_spec,
            }
        )
        assert rsp["code"] != 0, f"Expected unsupported extfs.address rejection, got {rsp}"
        unsupported_err = (rsp.get("message") or "").lower()
        assert (
            "extfs" in unsupported_err
            and "address" in unsupported_err
            and ("not allowed" in unsupported_err or "not supported" in unsupported_err)
        ), rsp
        unsupported_serialized = json.dumps(rsp)
        assert "AKIA_UNSUPPORTED_KEY_SENTINEL" not in unsupported_serialized, rsp
        assert "SECRET_UNSUPPORTED_KEY_SENTINEL" not in unsupported_serialized, rsp

        # 4. Path traversal, unsupported scheme, and non-canonical metadata anchor in snapshotMetadataURI
        # must each fail for their own distinct validation reason.
        traversal_uri = f"s3://{self.storage_client.bucket_name}/snapshots/../../escape/snapshots/1/metadata/1.json"
        rsp = self.snapshot_client.snapshot_restore_external(
            {"targetCollectionName": target_collection, "snapshotMetadataURI": traversal_uri}
        )
        assert rsp["code"] != 0, f"Expected path traversal rejection for {traversal_uri}, got {rsp}"
        traversal_err = (rsp.get("message") or "").lower()
        assert "path traversal" in traversal_err and "must end with" not in traversal_err, rsp

        unsupported_scheme_uri = "ftp://example.com/bucket/snapshots/1/metadata/1.json"
        rsp = self.snapshot_client.snapshot_restore_external(
            {"targetCollectionName": target_collection, "snapshotMetadataURI": unsupported_scheme_uri}
        )
        assert rsp["code"] != 0, f"Expected unsupported scheme rejection for {unsupported_scheme_uri}, got {rsp}"
        scheme_err = (rsp.get("message") or "").lower()
        assert "scheme" in scheme_err and "not supported" in scheme_err and "must end with" not in scheme_err, rsp

        non_canonical_uri = (
            f"s3://{self.storage_client.bucket_name}/nonexistent_snapshot_{uuid4().hex}/_snapshot/metadata.json"
        )
        rsp = self.snapshot_client.snapshot_restore_external(
            {"targetCollectionName": target_collection, "snapshotMetadataURI": non_canonical_uri}
        )
        assert rsp["code"] != 0, f"Expected non-canonical anchor rejection for {non_canonical_uri}, got {rsp}"
        anchor_err = (rsp.get("message") or "").lower()
        assert "must end with" in anchor_err and "snapshots/{collectionid}/metadata/{snapshotid}.json" in anchor_err, (
            rsp
        )

        # 5. Missing external snapshot metadata object at a valid canonical URI must fail with a missing-object error.
        missing_uri = (
            f"s3://{self.storage_client.bucket_name}/nonexistent_snapshot_{uuid4().hex}/snapshots/1/metadata/1.json"
        )
        rsp = self.snapshot_client.snapshot_restore_external(
            {"targetCollectionName": target_collection, "snapshotMetadataURI": missing_uri}
        )
        missing_markers = ("not found", "nosuchkey", "no such key", "key not found", "does not exist")
        if rsp["code"] == 0:
            self.collection_client.name_list.append(("default", target_collection))
            restore_rsp = self._wait_restore_terminal(rsp["data"]["jobId"])
            assert restore_rsp["data"]["state"] == "RestoreSnapshotFailed", restore_rsp
            err_text = (restore_rsp["data"].get("reason") or "").lower()
            assert any(marker in err_text for marker in missing_markers), restore_rsp
        else:
            err_text = (rsp.get("message") or "").lower()
            assert "must end with" not in err_text, f"URI failed anchor validation instead of object lookup: {rsp}"
            assert "failed to read" in err_text and any(marker in err_text for marker in missing_markers), rsp

    @pytest.mark.tags(CaseLabel.L2)
    def test_snapshot_export_failure_sanitizes_credentials_and_corrupt_external_restore_leaves_no_residuals(self):
        """
        target: verify failed export sanitizes credentials and corrupted external restore fails without residual objects
        method: (1) export with bogus bucket and sentinel credentials -> verify failure does not leak credentials;
                (2) export a 2-segment snapshot -> confirm exported data files span at least two distinct segments ->
                remove one segment's data object in MinIO -> restore_external -> verify job fails cleanly, target
                collection is not left partially readable, and no residual objects remain under the target prefix
        expected: credential sentinels never appear in failure reason, and corrupt external restore reaches
                  RestoreSnapshotFailed with no accessible partial data or residual target objects (deterministic
                  deletion of confirmed partial writes is verified in TestCopySegmentTask_CleanupCopiedFiles)
        """
        source_collection = gen_collection_name(prefix="rest_snap_fail_src")
        corrupt_target_collection = gen_collection_name(prefix="rest_snap_corrupt_dst")
        snapshot_name = f"rest_snap_fail_{uuid4().hex}"
        snapshot_payload = {"collectionName": source_collection, "snapshotName": snapshot_name}

        rsp = self.collection_client.collection_create(
            {
                "collectionName": source_collection,
                "schema": {
                    "autoId": False,
                    "enableDynamicField": False,
                    "fields": [
                        {"fieldName": "id", "dataType": "Int64", "isPrimary": True},
                        {"fieldName": "vector", "dataType": "FloatVector", "elementTypeParams": {"dim": "8"}},
                    ],
                },
                "indexParams": [
                    {"fieldName": "vector", "indexName": "vector", "indexType": "FLAT", "metricType": "L2"}
                ],
            }
        )
        assert rsp["code"] == 0, rsp

        # Flush two separate segments so one segment can be corrupted while the other remains valid.
        for batch in (
            [{"id": i, "vector": [float(i) / 8.0] * 8} for i in range(8)],
            [{"id": i, "vector": [float(i) / 8.0] * 8} for i in range(8, 16)],
        ):
            rsp = self.vector_client.vector_insert({"collectionName": source_collection, "data": batch})
            assert rsp["code"] == 0, rsp
            self._flush_collection(source_collection)

        rsp = self.snapshot_client.snapshot_create(snapshot_payload)
        assert rsp["code"] == 0, rsp
        self._snapshots_to_cleanup.append(snapshot_payload)

        # Part A: Submit a valid export spec inheriting the instance endpoint with dummy sentinel credentials
        # against a non-existent bucket; verify async job reaches ExportSnapshotFailed without leaking secrets.
        bad_spec = json.dumps(
            {
                "extfs": {
                    "access_key_id": "AKIA_EXPORT_LEAK_SENTINEL",
                    "access_key_value": "SECRET_EXPORT_LEAK_SENTINEL",
                }
            }
        )
        rsp = self.snapshot_client.snapshot_export(
            {
                **snapshot_payload,
                "targetS3Path": f"s3://nonexistent-bucket-{uuid4().hex}/export_fail",
                "externalSpec": bad_spec,
            }
        )
        assert rsp["code"] == 0, f"Expected valid externalSpec export submission to allocate a job, got {rsp}"
        export_fail_job_id = rsp["data"]["jobId"]
        assert int(export_fail_job_id) > 0, rsp
        export_fail_rsp = self._wait_export_terminal(export_fail_job_id)
        assert export_fail_rsp["data"]["state"] == "ExportSnapshotFailed", export_fail_rsp
        assert export_fail_rsp["data"].get("reason"), export_fail_rsp
        serialized = json.dumps(export_fail_rsp)
        assert "AKIA_EXPORT_LEAK_SENTINEL" not in serialized, serialized
        assert "SECRET_EXPORT_LEAK_SENTINEL" not in serialized, serialized

        # Part B: Export valid 2-segment snapshot, corrupt one exported data file in MinIO, and restore.
        export_prefix = f"snapshot_export_corrupt_{uuid4().hex}"
        self._export_prefixes_to_cleanup.append(export_prefix)
        rsp = self.snapshot_client.snapshot_export({**snapshot_payload, "targetS3Path": export_prefix})
        assert rsp["code"] == 0, rsp
        export_rsp = self._wait_export_terminal(rsp["data"]["jobId"])
        assert export_rsp["data"]["state"] == "ExportSnapshotCompleted", export_rsp
        snapshot_metadata_uri = export_rsp["data"]["snapshotMetadataURI"]

        storage = self.storage_client
        export_bucket, _ = self._parse_snapshot_object_uri(snapshot_metadata_uri)
        self._export_prefixes_to_cleanup.remove(export_prefix)
        self._export_prefixes_to_cleanup.append((export_bucket, export_prefix))
        exported_objects = [
            obj.object_name
            for obj in storage.client.list_objects(export_bucket, prefix=export_prefix + "/", recursive=True)
        ]
        # Delete one segment's insert_log data file after verifying the export contains data files
        # from at least two distinct segments.
        data_objects = [
            name
            for name in exported_objects
            if "/insert_log/" in name and not name.endswith(".json") and not name.endswith(".avro")
        ]
        exported_segments = {}
        for name in data_objects:
            seg_match = re.search(r"/insert_log/\d+/\d+/(\d+)/", name)
            assert seg_match, f"Unexpected exported insert_log data object path: {name!r}"
            exported_segments.setdefault(seg_match.group(1), []).append(name)
        assert len(exported_segments) >= 2, (
            f"Expected exported segment data objects from at least 2 distinct segments under "
            f"{export_bucket}/{export_prefix}, got segments={sorted(exported_segments)} from {exported_objects}"
        )
        removed_object = exported_segments[sorted(exported_segments)[0]][0]
        storage.client.remove_object(export_bucket, removed_object)

        self.collection_client.name_list.append(("default", corrupt_target_collection))
        rsp = self.snapshot_client.snapshot_restore_external(
            {
                "targetCollectionName": corrupt_target_collection,
                "snapshotMetadataURI": snapshot_metadata_uri,
            }
        )
        assert rsp["code"] == 0, rsp
        restore_rsp = self._wait_restore_terminal(rsp["data"]["jobId"])
        assert restore_rsp["data"]["state"] == "RestoreSnapshotFailed", restore_rsp
        reason = restore_rsp["data"].get("reason") or ""
        assert reason, restore_rsp

        # Before teardown, verify partial data is inaccessible on the target collection.
        desc_rsp = self.collection_client.collection_describe(corrupt_target_collection)
        load_rsp = self.collection_client.collection_load(collection_name=corrupt_target_collection)
        if desc_rsp["code"] != 0:
            assert load_rsp["code"] != 0, f"Unfinalized restoring collection should not load: {load_rsp}"
        elif load_rsp["code"] == 0:
            load_deadline = time.monotonic() + 120
            load_state_rsp = None
            while time.monotonic() < load_deadline:
                load_state_rsp = self.collection_client.collection_load_state(collection_name=corrupt_target_collection)
                assert load_state_rsp["code"] == 0, load_state_rsp
                if load_state_rsp["data"]["loadState"] == "LoadStateLoaded":
                    break
                time.sleep(1)
            else:
                pytest.fail(f"corrupt target collection did not finish loading: {load_state_rsp}")

        query_rsp = self.vector_client.vector_query(
            {
                "collectionName": corrupt_target_collection,
                "filter": "",
                "outputFields": ["count(*)"],
                "consistencyLevel": "Strong",
            }
        )
        if desc_rsp["code"] != 0:
            assert query_rsp["code"] != 0, f"Unfinalized restoring collection should not query: {query_rsp}"
        else:
            # Check query independently of load_rsp so a failed load can never mask readable partial rows.
            assert query_rsp["code"] != 0 or query_rsp["data"] == [{"count(*)": 0}], (
                f"Partial data became accessible after failed restore: load={load_rsp}, query={query_rsp}"
            )

        # Before teardown, verify no residual objects remain under the target collection prefix.
        source_desc_rsp = self.collection_client.collection_describe(source_collection)
        assert source_desc_rsp["code"] == 0 and source_desc_rsp.get("data", {}).get("collectionID"), source_desc_rsp
        source_coll_id = str(source_desc_rsp["data"]["collectionID"])

        described_id = desc_rsp.get("data", {}).get("collectionID") if desc_rsp["code"] == 0 else None
        target_coll_id = str(described_id) if described_id else None
        target_root = None
        target_bucket = export_bucket
        copy_match = re.search(r"\bfrom\s+([^\s]+)\s+to\s+([^\s]+)", reason)
        if copy_match:
            src_raw = copy_match.group(1).rstrip(".,;:\"'")
            dst_raw = copy_match.group(2).rstrip(".,;:\"'")
            src_bucket, src_key = self._parse_snapshot_object_uri(src_raw, default_bucket=export_bucket)
            assert src_bucket == export_bucket and src_key == removed_object, (
                f"Expected copy failure source {src_raw!r} to match removed object {removed_object!r}: {restore_rsp}"
            )
            target_bucket, dst_path = self._parse_snapshot_object_uri(dst_raw, default_bucket=export_bucket)
            path_match = re.match(r"^(?:(.*?)/)?insert_log/(\d+)/", dst_path.lstrip("/"))
            assert path_match, f"Unexpected copy destination: {dst_path!r}"
            target_root = path_match.group(1) or ""
            copy_id = path_match.group(2)
            assert target_coll_id is None or target_coll_id == copy_id, (
                f"Restore target ID mismatch: describe={target_coll_id}, copy={copy_id}"
            )
            target_coll_id = copy_id
        else:
            # A storage error without a copy clause must still identify this exact missing key.
            missing_markers = ("not found", "nosuchkey", "no such key", "does not exist")
            assert any(marker in reason.lower() for marker in missing_markers) and re.search(
                rf"(?<![\w./-]){re.escape(removed_object)}(?![\w./-])", reason
            ), f"Expected missing object {removed_object!r} in restore failure: {reason}"
        assert target_coll_id, (
            f"Could not determine target collection ID from failure reason or describe: {restore_rsp}"
        )

        # Validate the storage root prefix against known live source objects before trusting an empty listing
        # (REST fixture defaults to 'file' while Milvus defaults to 'files').
        # A same-instance copy must use the live source root. Never fall back from an explicit destination.
        candidate_roots = [target_root] if target_root is not None else [storage.root_path.strip("/"), "files", ""]

        root_prefix = None
        for cand in candidate_roots:
            source_insert_prefix = f"{cand}/insert_log/{source_coll_id}/" if cand else f"insert_log/{source_coll_id}/"
            if any(storage.client.list_objects(target_bucket, prefix=source_insert_prefix, recursive=True)):
                root_prefix = cand
                break
        assert root_prefix is not None, (
            f"Could not validate storage root prefix against live source collection {source_coll_id} "
            f"in bucket {target_bucket}; tried {candidate_roots}"
        )

        target_prefixes = [
            f"{root_prefix}/{subdir}/{target_coll_id}/" if root_prefix else f"{subdir}/{target_coll_id}/"
            for subdir in ("insert_log", "stats_log", "delta_log")
        ]
        cleanup_deadline = time.monotonic() + 60
        remaining_objects = []
        while time.monotonic() < cleanup_deadline:
            remaining_objects = [
                obj.object_name
                for prefix in target_prefixes
                for obj in storage.client.list_objects(target_bucket, prefix=prefix, recursive=True)
            ]
            if not remaining_objects:
                break
            time.sleep(2)
        assert not remaining_objects, (
            f"Residual objects remained under failed restore target collection {target_coll_id} "
            f"before teardown: {remaining_objects}"
        )
