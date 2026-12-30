import io
import json
import math
import os
import posixpath
import re
import subprocess
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from urllib.parse import unquote, urlparse, urlsplit

import numpy as np
import pytest
import requests
from base.client_v2_base import TestMilvusClientV2Base
from common import common_func as cf
from common import common_type as ct
from common import external_table_common as etc
from common.common_type import CaseLabel, CheckTasks
from ml_dtypes import bfloat16
from pymilvus import DataType, Function, FunctionType, MilvusException
from pymilvus.client.embedding_list import EmbeddingList
from utils.util_log import test_log as log

prefix = "snapshot"
default_dim = 128


def wait_for_restore_complete(testcase, client, job_id, timeout=60):
    """Wait for restore snapshot job to complete"""
    start_time = time.time()
    while time.time() - start_time < timeout:
        state, _ = testcase.get_restore_snapshot_state(client, job_id)
        if state.state == "RestoreSnapshotCompleted":
            return
        if state.state == "RestoreSnapshotFailed":
            raise Exception(f"Restore snapshot failed: {state.reason}")
        time.sleep(1)
    raise TimeoutError(f"Restore snapshot job {job_id} did not complete within {timeout}s")


def wait_for_restore_terminal(testcase, client, job_id, timeout=60):
    """Wait for restore snapshot job to reach a terminal state."""
    start_time = time.time()
    while time.time() - start_time < timeout:
        state, _ = testcase.get_restore_snapshot_state(client, job_id)
        if state.state in ("RestoreSnapshotCompleted", "RestoreSnapshotFailed"):
            return state
        time.sleep(1)
    raise TimeoutError(f"Restore snapshot job {job_id} did not reach terminal state within {timeout}s")


default_nb = 3000
default_nq = 2
default_limit = 10
default_search_exp = "id >= 0"
default_primary_key_field_name = "id"
default_vector_field_name = "vector"
default_float_field_name = ct.default_float_field_name
default_string_field_name = ct.default_string_field_name


class TestMilvusClientSnapshotBase(TestMilvusClientV2Base):
    skip_global_role_cleanup = True

    def setup_method(self, method):
        super().setup_method(method)
        self.tear_down_collection_names = []
        self.resource_group_list = []

    @staticmethod
    def _snapshot_uri_object_key(s3_location, bucket):
        """Normalize a snapshot s3_location URI or relative key to its object key inside bucket."""
        loc = (s3_location or "").strip()
        if "://" not in loc:
            return loc.lstrip("/")

        uri = urlsplit(loc)
        assert uri.netloc and uri.username is None, "Expected a snapshot bucket or endpoint without credentials"
        uri_bucket = uri.netloc
        key = uri.path.lstrip("/")
        if uri.scheme in ("minio", "http", "https", "az", "azure"):
            uri_bucket, _, key = key.partition("/")
            uri_bucket = unquote(uri_bucket)
        assert uri_bucket == bucket, f"Expected snapshot bucket {bucket!r}, got {uri_bucket!r}"
        assert key, "Missing snapshot object key"
        return unquote(key)

    @staticmethod
    def _read_minio_bytes(store, bucket, key):
        resp = store.get_object(bucket, key)
        try:
            return resp.read()
        finally:
            resp.close()
            resp.release_conn()

    @classmethod
    def _verify_restored_index_ownership(
        cls,
        store,
        bucket,
        s3_location,
        source_collection_id,
        restored_collection_id,
        expected_physical_indexes,
        expected_total_rows,
        expected_text_index_field_ids=(),
    ):
        """Verify captured snapshot manifests, physical index objects, and prebuilt text index stats."""
        import fastavro

        metadata_key = cls._snapshot_uri_object_key(s3_location, bucket)
        anchor = re.fullmatch(r"(?:(.*)/)?snapshots/[0-9]+/metadata/[0-9]+\.json", metadata_key)
        assert anchor, f"Unexpected snapshot metadata key format: {metadata_key}"
        root = anchor.group(1) or ""
        metadata = json.loads(cls._read_minio_bytes(store, bucket, metadata_key))
        manifest_list = metadata.get("manifest_list") or []
        assert manifest_list, f"Snapshot {metadata_key} has no segment manifests: {metadata}"

        packed_manifests = {}
        for item in metadata.get("storagev2_manifest_list") or []:
            manifest_ref = json.loads(item["manifest"])
            base_path = cls._snapshot_uri_object_key(manifest_ref["base_path"], bucket).rstrip("/")
            ver = int(manifest_ref["ver"])
            assert base_path and ver > 0, manifest_ref
            seg_id = int(item["segment_id"])
            assert seg_id not in packed_manifests, f"Duplicate storage manifest mapping for segment {seg_id}"
            packed_manifests[seg_id] = (base_path, ver)

        definitions = {int(idx["indexID"]): idx for idx in metadata.get("indexes", [])}
        # ResolveManifestIndexFiles accounts for all explicit builds before consulting any pinned manifest.
        pending = (
            {int(build) for build in metadata.get("build_ids", [])}
            if metadata.get("index_files_from_manifest")
            else set()
        )
        data_segments = []
        for raw_path in manifest_list:
            seg_key = cls._snapshot_uri_object_key(raw_path, bucket)
            records = list(fastavro.reader(io.BytesIO(cls._read_minio_bytes(store, bucket, seg_key))))
            assert len(records) == 1, f"Expected 1 record in {seg_key}, got {len(records)}"
            rec = records[0]
            for entry in rec.get("index_files") or []:
                pending.discard(int(entry["build_id"]))
            for section in ("text_index_files", "json_key_index_files"):
                for entry in rec.get(section) or []:
                    pending.discard(int((entry.get("stats") or {}).get("build_id", 0)))
            if int(rec.get("segment_level", 0)) == 1 or int(rec.get("num_of_rows", 0)) <= 0:
                continue
            data_segments.append(rec)
        assert data_segments, f"No L1 data segments in snapshot {metadata_key}"
        assert sum(int(seg["num_of_rows"]) for seg in data_segments) == expected_total_rows, (
            f"Snapshot row count mismatch: expected {expected_total_rows}, got {data_segments}"
        )

        source_marker = f"/{source_collection_id}/" if source_collection_id is not None else None
        verified_indexes = {}
        verified_text_indexes = {}
        resolved_builds = set()
        for seg in data_segments:
            seg_id = int(seg["segment_id"])
            part_id = int(seg["partition_id"])
            storage_version = int(seg["storage_version"])
            assert storage_version in (2, 3), seg
            if storage_version == 3:
                assert seg_id in packed_manifests, f"Segment {seg_id} missing from storagev2_manifest_list"
                base_path, ver = packed_manifests[seg_id]
                expected_base = posixpath.join(root, f"insert_log/{restored_collection_id}/{part_id}/{seg_id}")
                assert base_path == expected_base, (
                    f"Segment {seg_id} manifest base_path {base_path!r} != expected {expected_base!r}"
                )
                manifest_key = f"{base_path}/_metadata/manifest-{ver}.avro"
                assert store.stat_object(bucket, manifest_key).size > 0, f"Empty packed manifest {manifest_key}"
                manifest_records = list(fastavro.reader(io.BytesIO(cls._read_minio_bytes(store, bucket, manifest_key))))
                assert len(manifest_records) == 1, f"Expected 1 record in {manifest_key}, got {len(manifest_records)}"
                packed_manifest = manifest_records[0]

            entries = []
            seen_indexes = set()
            for entry in seg.get("index_files") or []:
                assert int(entry["segment_id"]) == seg_id, entry
                seen_indexes.add(int(entry["index_id"]))
                direct_paths = [
                    cls._snapshot_uri_object_key(path, bucket) for path in entry.get("index_file_paths") or []
                ]
                entries.append((entry, direct_paths))

            if storage_version == 3 and pending and seg.get("manifest_has_index"):
                for entry in packed_manifest.get("indexes") or []:
                    build = int(entry["build_id"])
                    if build not in pending:
                        continue
                    assert build not in resolved_builds, f"Duplicate packed build {build}"
                    assert int(entry["index_id"]) not in seen_indexes, f"Duplicate index on segment {seg_id}: {entry}"
                    assert int(entry["index_store_path_version"]) == 2, entry
                    seen_indexes.add(int(entry["index_id"]))
                    resolved_builds.add(build)
                    entries.append((entry, None))

            for entry, direct_paths in entries:
                definition = definitions.get(int(entry["index_id"]))
                assert definition and int(entry["field_id"]) == int(definition["fieldID"]), entry
                idx_name = definition["index_name"]
                if direct_paths is not None:
                    assert entry["index_name"] == idx_name, entry
                if idx_name not in expected_physical_indexes:
                    continue
                assert int(entry["num_rows"]) == int(seg["num_of_rows"]), entry
                paths = entry.get("index_file_keys") if direct_paths is None else direct_paths
                if not paths and int(entry.get("serialized_size", 0)) == 0:
                    continue
                assert int(entry.get("serialized_size", 0)) > 0, entry
                build, version = int(entry["build_id"]), int(entry["index_version"])
                assert build > 0 and version >= 0, entry
                if direct_paths is None:
                    rel_path = entry["path"]
                    assert rel_path and "://" not in rel_path and not rel_path.startswith("/"), entry
                    directory = posixpath.normpath(posixpath.join(base_path, "_index", rel_path))
                    names = entry["index_file_keys"]
                    files = [f"{directory}/{name}" for name in names]
                else:
                    files = direct_paths
                    assert files, entry
                    directory = posixpath.dirname(files[0])
                    assert all(posixpath.dirname(path) == directory for path in files), files
                    names = [posixpath.basename(path) for path in files]
                path_version = int(entry["index_store_path_version"])
                if path_version == 2:
                    assert storage_version == 3, entry
                    expected_dir = posixpath.join(base_path, "_index", str(build), str(version))
                elif path_version == 1:
                    expected_dir = posixpath.join(
                        root, f"index_v1/{restored_collection_id}/{part_id}/{seg_id}/{build}/{version}"
                    )
                else:
                    assert path_version == 0, f"Unsupported index path version: {path_version}"
                    expected_dir = posixpath.join(root, f"index_files/{build}/{version}/{part_id}/{seg_id}")
                assert directory == expected_dir, (
                    f"Index {idx_name} path version {path_version}: expected {expected_dir!r}, got {directory!r}"
                )
                assert names and len(names) == len(set(names)), entry
                assert all(name and "/" not in name and name not in (".", "..") for name in names), names
                for key in files:
                    if source_marker is not None:
                        assert source_marker not in f"/{key}", (
                            f"Restored index {idx_name} object {key!r} references source collection {source_collection_id}"
                        )
                    assert store.stat_object(bucket, key).size > 0, f"Index object {key!r} is empty"
                verified_indexes.setdefault(idx_name, set()).update(files)

            if storage_version == 2:
                names = {entry["index_name"] for entry in seg.get("index_files") or []}
                assert set(expected_physical_indexes) <= names, f"Missing explicit indexes on segment {seg_id}: {names}"
                # V2 stores complete text_log keys in the segment OCF, without a native manifest.
                text_stats = {int(item["field_id"]): item["stats"] for item in seg.get("text_index_files") or []}
                for field_id in expected_text_index_field_ids:
                    stats = text_stats.get(int(field_id))
                    assert stats and int(stats["field_id"]) == int(field_id) and stats["files"], (seg_id, field_id)
                    build, version = int(stats["build_id"]), int(stats["version"])
                    assert build > 0 and version >= 0, stats
                    directory = posixpath.join(
                        root, f"text_log/{build}/{version}/{restored_collection_id}/{part_id}/{seg_id}/{field_id}"
                    )
                    for path in stats["files"]:
                        key = cls._snapshot_uri_object_key(path, bucket)
                        assert posixpath.dirname(key) == directory, key
                        assert posixpath.basename(key) not in ("", ".", ".."), key
                        assert store.stat_object(bucket, key).size > 0, f"Empty text index object {key}"
                        verified_text_indexes.setdefault(f"text_index.{field_id}", set()).add(key)
                continue

            stats_map = packed_manifest.get("stats") or {}
            stats_root = f"{base_path}/_stats/"
            for field_id in expected_text_index_field_ids:
                stat_key = f"text_index.{field_id}"
                stat_entry = stats_map.get(stat_key)
                assert stat_entry is not None, (
                    f"Segment {seg_id} manifest {manifest_key} missing prebuilt {stat_key!r}; "
                    f"stats keys={sorted(stats_map)}"
                )
                raw_paths = stat_entry.get("paths") or []
                assert raw_paths, f"Segment {seg_id} stat {stat_key!r} has empty paths: {stat_entry}"
                resolved_paths = []
                for raw_stat_path in raw_paths:
                    assert raw_stat_path and "://" not in raw_stat_path, stat_entry
                    if raw_stat_path.startswith(stats_root):
                        resolved = posixpath.normpath(raw_stat_path)
                    else:
                        assert not raw_stat_path.startswith("/"), stat_entry
                        resolved = posixpath.normpath(posixpath.join(base_path, "_stats", raw_stat_path))
                    assert resolved.startswith(stats_root), (
                        f"Text index {stat_key!r} object {resolved!r} escapes target segment stats root {stats_root!r}"
                    )
                    if source_marker is not None:
                        assert source_marker not in f"/{resolved}", (
                            f"Restored text index {stat_key!r} object {resolved!r} references source collection "
                            f"{source_collection_id}"
                        )
                    assert store.stat_object(bucket, resolved).size > 0, f"Text index object {resolved!r} is empty"
                    resolved_paths.append(resolved)
                verified_text_indexes.setdefault(stat_key, set()).update(resolved_paths)

        assert pending == resolved_builds, f"Unresolved snapshot builds: {sorted(pending - resolved_builds)}"
        missing = set(expected_physical_indexes) - set(verified_indexes)
        assert not missing, (
            f"Snapshot {metadata_key} missing nonempty physical index objects for {sorted(missing)}; "
            f"verified={sorted(verified_indexes)}"
        )
        missing_text = {f"text_index.{fid}" for fid in expected_text_index_field_ids} - set(verified_text_indexes)
        assert not missing_text, (
            f"Snapshot {metadata_key} missing nonempty prebuilt text index entries for {sorted(missing_text)}; "
            f"verified={sorted(verified_text_indexes)}"
        )
        return {
            **{name: sorted(keys) for name, keys in verified_indexes.items()},
            **{name: sorted(keys) for name, keys in verified_text_indexes.items()},
        }


class TestMilvusClientSnapshotDefault(TestMilvusClientSnapshotBase):
    """Test snapshot basic operations - L0 smoke tests"""

    @pytest.mark.tags(CaseLabel.L0)
    def test_snapshot_create_list_describe_drop(self):
        """
        target: test basic snapshot lifecycle
        method: create -> list -> describe -> drop
        expected: all operations succeed
        """
        client = self._client()
        collection_name = cf.gen_collection_name_by_testcase_name()
        snapshot_name = cf.gen_unique_str(prefix)

        # 1. Create collection and insert data
        self.create_collection(client, collection_name, default_dim)
        rng = np.random.default_rng(seed=19530)
        rows = [
            {
                default_primary_key_field_name: i,
                default_vector_field_name: list(rng.random((1, default_dim))[0]),
                default_float_field_name: i * 1.0,
                default_string_field_name: str(i),
            }
            for i in range(default_nb)
        ]
        self.insert(client, collection_name, rows)
        self.flush(client, collection_name)

        # 2. Create snapshot
        self.create_snapshot(client, snapshot_name, collection_name, description="Test snapshot for L0")

        # 3. List snapshots
        snapshots, _ = self.list_snapshots(client, collection_name=collection_name)
        assert snapshot_name in snapshots, f"Snapshot {snapshot_name} not found in list"

        # 4. Describe snapshot
        info, _ = self.describe_snapshot(client, snapshot_name, collection_name)
        assert info.name == snapshot_name
        assert info.collection_name == collection_name
        assert info.create_ts > 0

        # 5. Drop snapshot
        self.drop_snapshot(client, snapshot_name, collection_name)

        # 6. Verify snapshot is dropped
        snapshots, _ = self.list_snapshots(client, collection_name=collection_name)
        assert snapshot_name not in snapshots, f"Snapshot {snapshot_name} should be dropped"

    @pytest.mark.tags(CaseLabel.L0)
    def test_snapshot_restore_basic(self):
        """
        target: test basic snapshot restore flow
        method: create snapshot -> restore to new collection -> verify data
        expected: restored collection has same data count
        """
        client = self._client()
        collection_name = cf.gen_collection_name_by_testcase_name()
        snapshot_name = cf.gen_unique_str(prefix)
        restored_collection_name = cf.gen_unique_str(prefix + "_restored")

        # 1. Create collection and insert data
        self.create_collection(client, collection_name, default_dim)
        rng = np.random.default_rng(seed=19530)
        rows = [
            {
                default_primary_key_field_name: i,
                default_vector_field_name: list(rng.random((1, default_dim))[0]),
                default_float_field_name: i * 1.0,
                default_string_field_name: str(i),
            }
            for i in range(default_nb)
        ]
        self.insert(client, collection_name, rows)
        self.flush(client, collection_name)

        # 2. Create snapshot
        self.create_snapshot(client, snapshot_name, collection_name)

        # 3. Restore snapshot to new collection
        job_id, _ = self.restore_snapshot(client, snapshot_name, collection_name, restored_collection_name)
        assert job_id > 0, "restore_snapshot should return a valid job_id"

        # 4. Wait for restore to complete
        wait_for_restore_complete(self, client, job_id)

        # 5. Verify restored collection data count
        self.load_collection(client, restored_collection_name)
        res, _ = self.query(client, restored_collection_name, filter="", output_fields=["count(*)"])
        restored_count = res[0]["count(*)"]
        assert restored_count == default_nb, f"Restored collection should have {default_nb} rows, got {restored_count}"

        # 6. Cleanup
        self.drop_snapshot(client, snapshot_name, collection_name)
        self.drop_collection(client, restored_collection_name)


class TestMilvusClientSnapshotCreateInvalid(TestMilvusClientSnapshotBase):
    """Test create_snapshot with invalid parameters - L1"""

    @pytest.mark.tags(CaseLabel.L1)
    @pytest.mark.parametrize("snapshot_name", ["", None])
    def test_snapshot_create_invalid_name(self, snapshot_name):
        """
        target: test create snapshot with invalid name
        method: create snapshot with empty/None name
        expected: raise exception with proper error message (SDK validates)
        """
        client = self._client()
        collection_name = cf.gen_collection_name_by_testcase_name()
        self.create_collection(client, collection_name, default_dim)

        # SDK validates snapshot_name and raises ParamError
        error = {ct.err_code: 1, ct.err_msg: "snapshot_name must be a non-empty string"}
        self.create_snapshot(client, snapshot_name, collection_name, check_task=CheckTasks.err_res, check_items=error)

    @pytest.mark.tags(CaseLabel.L1)
    def test_snapshot_create_whitespace_name(self):
        """
        target: test create snapshot with whitespace-only name
        method: create snapshot with name containing only spaces
        expected: should raise exception with "snapshot name should be not empty"

        Fixed in PR #47096: Server now validates snapshot names using standard naming rules.
        """
        client = self._client()
        collection_name = cf.gen_collection_name_by_testcase_name()
        self.create_collection(client, collection_name, default_dim)

        # Server validates snapshot name and rejects whitespace-only names
        error = {ct.err_code: 1100, ct.err_msg: "snapshot name should be not empty"}
        self.create_snapshot(client, " ", collection_name, check_task=CheckTasks.err_res, check_items=error)

    @pytest.mark.tags(CaseLabel.L1)
    def test_snapshot_create_collection_not_exist(self):
        """
        target: test create snapshot for non-existent collection
        method: create snapshot for collection that doesn't exist
        expected: raise exception
        """
        client = self._client()
        snapshot_name = cf.gen_unique_str(prefix)
        non_existent_collection = cf.gen_unique_str("non_existent")

        error = {ct.err_code: 100, ct.err_msg: "collection not found"}
        self.create_snapshot(
            client, snapshot_name, non_existent_collection, check_task=CheckTasks.err_res, check_items=error
        )

    @pytest.mark.tags(CaseLabel.L1)
    def test_snapshot_create_duplicate_name(self):
        """
        target: test create snapshot with duplicate name
        method: create two snapshots with same name
        expected: second creation should fail
        """
        client = self._client()
        collection_name = cf.gen_collection_name_by_testcase_name()
        snapshot_name = cf.gen_unique_str(prefix)

        self.create_collection(client, collection_name, default_dim)
        self.create_snapshot(client, snapshot_name, collection_name)

        # Try to create another snapshot with same name
        error = {ct.err_code: 1, ct.err_msg: "already exists"}
        self.create_snapshot(client, snapshot_name, collection_name, check_task=CheckTasks.err_res, check_items=error)

        # Cleanup
        self.drop_snapshot(client, snapshot_name, collection_name)

    @pytest.mark.tags(CaseLabel.L1)
    def test_snapshot_create_empty_collection(self):
        """
        target: test create snapshot for empty collection
        method: create snapshot for collection with no data
        expected: snapshot should be created successfully
        """
        client = self._client()
        collection_name = cf.gen_collection_name_by_testcase_name()
        snapshot_name = cf.gen_unique_str(prefix)

        self.create_collection(client, collection_name, default_dim)
        self.create_snapshot(client, snapshot_name, collection_name)

        # Verify snapshot exists
        snapshots, _ = self.list_snapshots(client, collection_name=collection_name)
        assert snapshot_name in snapshots

        # Cleanup
        self.drop_snapshot(client, snapshot_name, collection_name)

    @pytest.mark.tags(CaseLabel.L1)
    def test_snapshot_create_same_name_different_collections(self):
        """
        target: test that snapshot name uniqueness is per-collection, not global
        method: create the same snapshot_name under two different collections
        expected: both succeed; describe returns the owning collection for each
        note: server enforces uniqueness keyed by (collection_id, snapshot_name),
              see internal/datacoord/services.go:2093-2099
        """
        client = self._client()
        col_a = cf.gen_collection_name_by_testcase_name() + "_a"
        col_b = cf.gen_collection_name_by_testcase_name() + "_b"
        shared_snapshot = cf.gen_unique_str(prefix + "_shared")

        self.create_collection(client, col_a, default_dim)
        self.create_collection(client, col_b, default_dim)

        # Both snapshot creations should succeed under different collections
        self.create_snapshot(client, shared_snapshot, col_a)
        self.create_snapshot(client, shared_snapshot, col_b)

        # Each collection's list returns its own snapshot
        snaps_a, _ = self.list_snapshots(client, collection_name=col_a)
        snaps_b, _ = self.list_snapshots(client, collection_name=col_b)
        assert shared_snapshot in snaps_a
        assert shared_snapshot in snaps_b

        # describe returns the owning collection id/name, not the other one
        info_a, _ = self.describe_snapshot(client, shared_snapshot, col_a)
        info_b, _ = self.describe_snapshot(client, shared_snapshot, col_b)
        assert info_a.collection_name == col_a
        assert info_b.collection_name == col_b

        # Cleanup
        self.drop_snapshot(client, shared_snapshot, col_a)
        self.drop_snapshot(client, shared_snapshot, col_b)
        self.drop_collection(client, col_a)
        self.drop_collection(client, col_b)


class TestMilvusClientSnapshotDropInvalid(TestMilvusClientSnapshotBase):
    """Test drop_snapshot with invalid parameters - L1"""

    @pytest.mark.tags(CaseLabel.L1)
    @pytest.mark.parametrize("snapshot_name", ["", None])
    def test_snapshot_drop_invalid_name(self, snapshot_name):
        """
        target: test drop snapshot with invalid name
        method: drop snapshot with empty/None name
        expected: raise exception with proper error message (SDK validates)
        """
        client = self._client()

        # SDK validates snapshot_name and raises ParamError before checking collection_name
        error = {ct.err_code: 1, ct.err_msg: "snapshot_name must be a non-empty string"}
        self.drop_snapshot(client, snapshot_name, "", check_task=CheckTasks.err_res, check_items=error)

    @pytest.mark.tags(CaseLabel.L1)
    def test_snapshot_drop_whitespace_name(self):
        """
        target: test drop snapshot with whitespace-only name
        method: drop snapshot with name containing only spaces
        expected: should raise exception with "snapshot name should be not empty"

        Fixed in PR #47096: Server now validates snapshot names using standard naming rules.
        """
        client = self._client()
        collection_name = cf.gen_collection_name_by_testcase_name()
        self.create_collection(client, collection_name, default_dim)

        # Server validates snapshot name and rejects whitespace-only names
        error = {ct.err_code: 1100, ct.err_msg: "snapshot name should be not empty"}
        self.drop_snapshot(client, " ", collection_name, check_task=CheckTasks.err_res, check_items=error)

    @pytest.mark.tags(CaseLabel.L1)
    def test_snapshot_drop_not_exist(self):
        """
        target: test drop non-existent snapshot (idempotent)
        method: drop snapshot that doesn't exist
        expected: should succeed (idempotent behavior)
        """
        client = self._client()
        collection_name = cf.gen_collection_name_by_testcase_name()
        self.create_collection(client, collection_name, default_dim)
        snapshot_name = cf.gen_unique_str("non_existent")

        # Should not raise exception (idempotent)
        self.drop_snapshot(client, snapshot_name, collection_name)

    @pytest.mark.tags(CaseLabel.L1)
    def test_snapshot_drop_during_restore(self):
        """
        target: test drop snapshot while restore job is still in progress
        method: create snapshot -> start restore -> immediately drop snapshot
        expected: drop should fail with error about active restore operations
        verified: https://github.com/milvus-io/milvus/issues/47578
        """
        client = self._client()
        collection_name = cf.gen_collection_name_by_testcase_name()
        snapshot_name = cf.gen_unique_str(prefix)
        restored_collection_name = cf.gen_unique_str(prefix + "_restored")

        # 1. Create collection and insert data
        self.create_collection(client, collection_name, default_dim)
        rng = np.random.default_rng(seed=19530)
        rows = [
            {
                default_primary_key_field_name: i,
                default_vector_field_name: list(rng.random(default_dim)),
            }
            for i in range(default_nb)
        ]
        self.insert(client, collection_name, rows)
        self.flush(client, collection_name)

        # 2. Create snapshot
        self.create_snapshot(client, snapshot_name, collection_name)

        # 3. Start restore (creates CopySegment jobs referencing the snapshot)
        job_id, _ = self.restore_snapshot(client, snapshot_name, collection_name, restored_collection_name)

        # 4. Wait until restore is actively in progress (ref count registered)
        #    before attempting drop, to avoid timing-dependent flakiness
        start = time.time()
        while time.time() - start < 30:
            state, _ = self.get_restore_snapshot_state(client, job_id)
            if state.state not in ("RestoreSnapshotPending",):
                break
            time.sleep(0.5)
        log.info(f"Restore state before drop attempt: {state.state}")

        # 5. Attempt to drop the snapshot while restore is in progress.
        # PR #48143 introduced pin-based protection: restore jobs pin the snapshot
        # and Drop fails with "active pins exist, unpin before dropping".
        error = {ct.err_code: 2601, ct.err_msg: "active pins exist"}
        self.drop_snapshot(client, snapshot_name, collection_name, check_task=CheckTasks.err_res, check_items=error)

        # 6. Wait for restore to complete
        wait_for_restore_complete(self, client, job_id)

        # 7. After restore completes, drop should succeed (ref count is 0)
        self.drop_snapshot(client, snapshot_name, collection_name)

        # 8. Verify snapshot is actually dropped
        snapshots, _ = self.list_snapshots(client, collection_name=collection_name)
        assert snapshot_name not in snapshots

        # Cleanup
        self.drop_collection(client, restored_collection_name)


class TestMilvusClientSnapshotListDescribe(TestMilvusClientSnapshotBase):
    """Test list_snapshots and describe_snapshot - L1"""

    @pytest.mark.tags(CaseLabel.L1)
    def test_snapshot_list_all(self):
        """
        target: test list all snapshots
        method: create multiple snapshots and list them
        expected: all snapshots should be in the list
        """
        client = self._client()
        collection_name = cf.gen_collection_name_by_testcase_name()
        snapshot_names = [cf.gen_unique_str(prefix) for _ in range(3)]

        self.create_collection(client, collection_name, default_dim)

        # Create multiple snapshots
        for name in snapshot_names:
            self.create_snapshot(client, name, collection_name)

        # List snapshots
        snapshots, _ = self.list_snapshots(client, collection_name=collection_name)
        for name in snapshot_names:
            assert name in snapshots, f"Snapshot {name} not found in list"

        # Cleanup
        for name in snapshot_names:
            self.drop_snapshot(client, name, collection_name)

    @pytest.mark.tags(CaseLabel.L1)
    def test_snapshot_list_by_collection(self):
        """
        target: test list snapshots filtered by collection
        method: create snapshots for different collections and filter by one
        expected: only snapshots for specified collection should be returned
        """
        client = self._client()
        collection_name1 = cf.gen_collection_name_by_testcase_name() + "_1"
        collection_name2 = cf.gen_collection_name_by_testcase_name() + "_2"
        snapshot_name1 = cf.gen_unique_str(prefix + "_1")
        snapshot_name2 = cf.gen_unique_str(prefix + "_2")

        self.create_collection(client, collection_name1, default_dim)
        self.create_collection(client, collection_name2, default_dim)

        self.create_snapshot(client, snapshot_name1, collection_name1)
        self.create_snapshot(client, snapshot_name2, collection_name2)

        # Filter by collection_name1
        snapshots, _ = self.list_snapshots(client, collection_name=collection_name1)
        assert snapshot_name1 in snapshots
        assert snapshot_name2 not in snapshots

        # Cleanup
        self.drop_snapshot(client, snapshot_name1, collection_name1)
        self.drop_snapshot(client, snapshot_name2, collection_name2)

    @pytest.mark.tags(CaseLabel.L1)
    def test_snapshot_list_empty(self):
        """
        target: test list snapshots when no snapshots exist
        method: list snapshots for collection with no snapshots
        expected: return empty list
        """
        client = self._client()
        collection_name = cf.gen_collection_name_by_testcase_name()

        self.create_collection(client, collection_name, default_dim)
        snapshots, _ = self.list_snapshots(client, collection_name=collection_name)
        assert len(snapshots) == 0, "Should return empty list"

    @pytest.mark.tags(CaseLabel.L1)
    def test_snapshot_describe_not_exist(self):
        """
        target: test describe non-existent snapshot
        method: describe snapshot that doesn't exist
        expected: raise exception
        """
        client = self._client()
        collection_name = cf.gen_collection_name_by_testcase_name()
        self.create_collection(client, collection_name, default_dim)
        snapshot_name = cf.gen_unique_str("non_existent")

        error = {ct.err_code: 1, ct.err_msg: "not found"}
        self.describe_snapshot(client, snapshot_name, collection_name, check_task=CheckTasks.err_res, check_items=error)

    @pytest.mark.tags(CaseLabel.L1)
    def test_snapshot_describe_with_description(self):
        """
        target: test describe snapshot with description
        method: create snapshot with description and describe it
        expected: description should be preserved
        """
        client = self._client()
        collection_name = cf.gen_collection_name_by_testcase_name()
        snapshot_name = cf.gen_unique_str(prefix)
        description = "Test description for snapshot"

        self.create_collection(client, collection_name, default_dim)
        self.create_snapshot(client, snapshot_name, collection_name, description=description)

        info, _ = self.describe_snapshot(client, snapshot_name, collection_name)
        assert info.description == description

        # Cleanup
        self.drop_snapshot(client, snapshot_name, collection_name)

    @pytest.mark.tags(CaseLabel.L2)
    def test_snapshot_list_by_db_name_from_other_context(self):
        """
        target: test list_snapshots honors the db_name kwarg from a default-db client
        method: create collection + snapshot in a non-default db using a db-bound client,
                then call list_snapshots(collection_name=<col>, db_name=<target_db>)
        expected: snapshot is returned; same call with db_name="default" returns empty/missing
        note: server requires collection_name for ListSnapshots
              (internal/proxy/task_snapshot.go:448-450)
        """
        client = self._client()
        target_db = cf.gen_unique_str("test_db_list")
        collection_name = cf.gen_collection_name_by_testcase_name()
        snapshot_name = cf.gen_unique_str(prefix)

        self.create_database(client, target_db)
        target_client = self._client(db_name=target_db)
        self.create_collection(target_client, collection_name, default_dim)
        self.create_snapshot(target_client, snapshot_name, collection_name)

        # query from default-db client via db_name kwarg
        snapshots, _ = self.list_snapshots(client, collection_name=collection_name, db_name=target_db)
        assert snapshot_name in snapshots, (
            f"{snapshot_name} missing when listing via db_name={target_db}, got {snapshots}"
        )

        # cleanup target-db resources with the target-db client
        self.drop_snapshot(target_client, snapshot_name, collection_name)
        self.drop_collection(target_client, collection_name)
        self.drop_database(client, target_db)

    @pytest.mark.tags(CaseLabel.L2)
    def test_snapshot_list_restore_jobs_by_db_name(self):
        """
        target: test list_restore_snapshot_jobs(db_name=X) filters by database
        method: create snapshot + trigger restore entirely in a non-default db
                (explicit source_db_name / target_db_name) -> list jobs via db_name
        expected: returned jobs include the one created in target db; default db sees none
        """
        client = self._client()
        target_db = cf.gen_unique_str("test_db_jobs")
        collection_name = cf.gen_collection_name_by_testcase_name()
        snapshot_name = cf.gen_unique_str(prefix)
        restored_name = cf.gen_unique_str(prefix + "_restored")

        self.create_database(client, target_db)
        target_client = self._client(db_name=target_db)
        self.create_collection(target_client, collection_name, default_dim)
        rng = np.random.default_rng(seed=19530)
        rows = [
            {
                default_primary_key_field_name: i,
                default_vector_field_name: list(rng.random(default_dim)),
            }
            for i in range(500)
        ]
        self.insert(target_client, collection_name, rows)
        self.flush(target_client, collection_name)
        self.create_snapshot(target_client, snapshot_name, collection_name)

        # Explicitly pin both source and target to target_db so the job is
        # recorded under target_db's DbId (default empty target_db_name
        # resolves to "default" on the server side)
        job_id, _ = self.restore_snapshot(
            target_client,
            snapshot_name,
            collection_name,
            restored_name,
            source_db_name=target_db,
            target_db_name=target_db,
        )
        wait_for_restore_complete(self, target_client, job_id)

        # list jobs via explicit db_name kwarg from default-db client
        jobs_target, _ = self.list_restore_snapshot_jobs(client, collection_name="", db_name=target_db)
        job_ids = [j.job_id for j in jobs_target]
        assert job_id in job_ids, f"Job {job_id} should appear when listing via db_name={target_db}, got {job_ids}"

        # jobs in default db must not include this job
        jobs_default, _ = self.list_restore_snapshot_jobs(client, collection_name="", db_name="default")
        default_job_ids = [j.job_id for j in jobs_default]
        assert job_id not in default_job_ids, f"Job {job_id} leaked into default db listing: {default_job_ids}"

        # Cleanup: both collections are in target_db
        self.drop_snapshot(target_client, snapshot_name, collection_name)
        self.drop_collection(target_client, collection_name)
        self.drop_collection(target_client, restored_name)
        self.drop_database(client, target_db)


class TestMilvusClientSnapshotRestoreInvalid(TestMilvusClientSnapshotBase):
    """Test restore_snapshot with invalid parameters - L1"""

    @pytest.mark.tags(CaseLabel.L1)
    def test_snapshot_restore_not_exist(self):
        """
        target: test restore non-existent snapshot
        method: restore snapshot that doesn't exist
        expected: raise exception
        """
        client = self._client()
        collection_name = cf.gen_collection_name_by_testcase_name()
        self.create_collection(client, collection_name, default_dim)
        snapshot_name = cf.gen_unique_str("non_existent")
        target_collection_name = cf.gen_unique_str(prefix + "_target")

        error = {ct.err_code: 1, ct.err_msg: "not found"}
        self.restore_snapshot(
            client,
            snapshot_name,
            collection_name,
            target_collection_name,
            check_task=CheckTasks.err_res,
            check_items=error,
        )

    @pytest.mark.tags(CaseLabel.L1)
    def test_snapshot_restore_collection_exist(self):
        """
        target: test restore snapshot to existing collection
        method: restore snapshot to collection that already exists
        expected: raise exception
        """
        client = self._client()
        collection_name = cf.gen_collection_name_by_testcase_name()
        snapshot_name = cf.gen_unique_str(prefix)
        target_collection_name = cf.gen_unique_str(prefix + "_target")

        # Create source collection and snapshot
        self.create_collection(client, collection_name, default_dim)
        self.create_snapshot(client, snapshot_name, collection_name)

        # Create target collection (should cause conflict)
        self.create_collection(client, target_collection_name, default_dim)

        error = {ct.err_code: 1100, ct.err_msg: "already exists in database"}
        res, _ = self.restore_snapshot(
            client,
            snapshot_name,
            collection_name,
            target_collection_name,
            check_task=CheckTasks.err_res,
            check_items=error,
        )
        assert res.code == error[ct.err_code], f"Unexpected restore error: {res}"

        # Cleanup
        self.drop_snapshot(client, snapshot_name, collection_name)


class TestMilvusClientSnapshotRestoreState(TestMilvusClientSnapshotBase):
    """Test get_restore_snapshot_state and list_restore_snapshot_jobs - L1"""

    @pytest.mark.tags(CaseLabel.L1)
    def test_snapshot_restore_state_not_exist(self):
        """
        target: test get restore state for non-existent job
        method: get state with invalid job_id
        expected: raise exception
        """
        client = self._client()
        invalid_job_id = 999999999

        error = {ct.err_code: 1, ct.err_msg: "not found"}
        self.get_restore_snapshot_state(client, invalid_job_id, check_task=CheckTasks.err_res, check_items=error)

    @pytest.mark.tags(CaseLabel.L1)
    def test_snapshot_list_restore_jobs(self):
        """
        target: test list restore snapshot jobs
        method: list all restore jobs
        expected: return list (may be empty)
        """
        client = self._client()

        jobs, _ = self.list_restore_snapshot_jobs(client)
        assert isinstance(jobs, list), "list_restore_snapshot_jobs should return a list"


class TestMilvusClientSnapshotDataTypes(TestMilvusClientSnapshotBase):
    """Test snapshot with various data types - L2"""

    @pytest.mark.tags(CaseLabel.L2)
    def test_snapshot_with_int64_pk(self):
        """
        target: test snapshot with Int64 primary key
        method: create collection with Int64 PK, snapshot and restore
        expected: PK values should be preserved
        """
        client = self._client()
        collection_name = cf.gen_collection_name_by_testcase_name()
        snapshot_name = cf.gen_unique_str(prefix)
        restored_collection_name = cf.gen_unique_str(prefix + "_restored")

        # Create collection with Int64 PK
        self.create_collection(client, collection_name, default_dim)
        rng = np.random.default_rng(seed=19530)
        rows = [
            {
                default_primary_key_field_name: i,
                default_vector_field_name: list(rng.random((1, default_dim))[0]),
            }
            for i in range(100)
        ]
        self.insert(client, collection_name, rows)
        self.flush(client, collection_name)

        # Create snapshot and restore
        self.create_snapshot(client, snapshot_name, collection_name)
        job_id, _ = self.restore_snapshot(client, snapshot_name, collection_name, restored_collection_name)
        wait_for_restore_complete(self, client, job_id)

        # Verify data
        self.load_collection(client, restored_collection_name)
        res, _ = self.query(client, restored_collection_name, filter="id >= 0", output_fields=["id"])
        assert len(res) == 100
        ids = sorted([r["id"] for r in res])
        assert ids == list(range(100))

        # Cleanup
        self.drop_snapshot(client, snapshot_name, collection_name)
        self.drop_collection(client, restored_collection_name)

    @pytest.mark.tags(CaseLabel.L2)
    def test_snapshot_with_varchar_pk(self):
        """
        target: test snapshot with VarChar primary key
        method: create collection with VarChar PK, snapshot and restore
        expected: PK values should be preserved
        """
        client = self._client()
        collection_name = cf.gen_collection_name_by_testcase_name()
        snapshot_name = cf.gen_unique_str(prefix)
        restored_collection_name = cf.gen_unique_str(prefix + "_restored")

        # Create collection with VarChar PK
        schema, _ = self.create_schema(client, enable_dynamic_field=False, auto_id=False)
        schema.add_field("pk", DataType.VARCHAR, is_primary=True, max_length=64)
        schema.add_field("vector", DataType.FLOAT_VECTOR, dim=default_dim)

        index_params, _ = self.prepare_index_params(client)
        index_params.add_index("vector", metric_type="COSINE")

        self.create_collection(client, collection_name, schema=schema, index_params=index_params)

        rng = np.random.default_rng(seed=19530)
        rows = [
            {
                "pk": f"key_{i}",
                "vector": list(rng.random((1, default_dim))[0]),
            }
            for i in range(100)
        ]
        self.insert(client, collection_name, rows)
        self.flush(client, collection_name)

        # Create snapshot and restore
        self.create_snapshot(client, snapshot_name, collection_name)
        job_id, _ = self.restore_snapshot(client, snapshot_name, collection_name, restored_collection_name)
        wait_for_restore_complete(self, client, job_id)

        # Verify data
        self.load_collection(client, restored_collection_name)
        res, _ = self.query(client, restored_collection_name, filter="pk like 'key_%'", output_fields=["pk"])
        assert len(res) == 100

        # Cleanup
        self.drop_snapshot(client, snapshot_name, collection_name)
        self.drop_collection(client, restored_collection_name)

    @pytest.mark.tags(CaseLabel.L2)
    def test_snapshot_with_multiple_vector_fields(self):
        """
        target: test snapshot with multiple vector fields
        method: create collection with FloatVector and BinaryVector, snapshot and restore
        expected: all vector data should be preserved
        """
        client = self._client()
        collection_name = cf.gen_collection_name_by_testcase_name()
        snapshot_name = cf.gen_unique_str(prefix)
        restored_collection_name = cf.gen_unique_str(prefix + "_restored")

        # Create collection with multiple vector fields
        schema, _ = self.create_schema(client, enable_dynamic_field=False, auto_id=False)
        schema.add_field("id", DataType.INT64, is_primary=True)
        schema.add_field("float_vector", DataType.FLOAT_VECTOR, dim=default_dim)
        schema.add_field("binary_vector", DataType.BINARY_VECTOR, dim=128)

        index_params, _ = self.prepare_index_params(client)
        index_params.add_index("float_vector", metric_type="COSINE")
        index_params.add_index("binary_vector", metric_type="HAMMING")

        self.create_collection(client, collection_name, schema=schema, index_params=index_params)

        rng = np.random.default_rng(seed=19530)
        rows = [
            {
                "id": i,
                "float_vector": list(rng.random((1, default_dim))[0]),
                "binary_vector": bytes(rng.integers(0, 256, size=16, dtype=np.uint8)),
            }
            for i in range(100)
        ]
        self.insert(client, collection_name, rows)
        self.flush(client, collection_name)

        # Create snapshot and restore
        self.create_snapshot(client, snapshot_name, collection_name)
        job_id, _ = self.restore_snapshot(client, snapshot_name, collection_name, restored_collection_name)
        wait_for_restore_complete(self, client, job_id)

        # Verify data count
        self.load_collection(client, restored_collection_name)
        res, _ = self.query(client, restored_collection_name, filter="id >= 0", output_fields=["count(*)"])
        assert res[0]["count(*)"] == 100

        # Cleanup
        self.drop_snapshot(client, snapshot_name, collection_name)
        self.drop_collection(client, restored_collection_name)

    @pytest.mark.tags(CaseLabel.L2)
    def test_snapshot_with_json_field(self):
        """
        target: test snapshot with JSON field
        method: create collection with JSON field, snapshot and restore
        expected: JSON data should be preserved
        """
        client = self._client()
        collection_name = cf.gen_collection_name_by_testcase_name()
        snapshot_name = cf.gen_unique_str(prefix)
        restored_collection_name = cf.gen_unique_str(prefix + "_restored")

        # Create collection with JSON field
        schema, _ = self.create_schema(client, enable_dynamic_field=False, auto_id=False)
        schema.add_field("id", DataType.INT64, is_primary=True)
        schema.add_field("vector", DataType.FLOAT_VECTOR, dim=default_dim)
        schema.add_field("metadata", DataType.JSON)

        index_params, _ = self.prepare_index_params(client)
        index_params.add_index("vector", metric_type="COSINE")

        self.create_collection(client, collection_name, schema=schema, index_params=index_params)

        rng = np.random.default_rng(seed=19530)
        rows = [
            {
                "id": i,
                "vector": list(rng.random((1, default_dim))[0]),
                "metadata": {"key": f"value_{i}", "number": i, "nested": {"a": i}},
            }
            for i in range(100)
        ]
        self.insert(client, collection_name, rows)
        self.flush(client, collection_name)

        # Create snapshot and restore
        self.create_snapshot(client, snapshot_name, collection_name)
        job_id, _ = self.restore_snapshot(client, snapshot_name, collection_name, restored_collection_name)
        wait_for_restore_complete(self, client, job_id)

        # Verify JSON data
        self.load_collection(client, restored_collection_name)
        res, _ = self.query(client, restored_collection_name, filter="id == 0", output_fields=["metadata"])
        assert res[0]["metadata"]["key"] == "value_0"

        # Cleanup
        self.drop_snapshot(client, snapshot_name, collection_name)
        self.drop_collection(client, restored_collection_name)

    @pytest.mark.tags(CaseLabel.L2)
    def test_snapshot_with_dynamic_field(self):
        """
        target: test snapshot with dynamic field
        method: create collection with dynamic field enabled, snapshot and restore
        expected: dynamic field data should be preserved
        """
        client = self._client()
        collection_name = cf.gen_collection_name_by_testcase_name()
        snapshot_name = cf.gen_unique_str(prefix)
        restored_collection_name = cf.gen_unique_str(prefix + "_restored")

        # Create collection with dynamic field
        schema, _ = self.create_schema(client, enable_dynamic_field=True, auto_id=False)
        schema.add_field("id", DataType.INT64, is_primary=True)
        schema.add_field("vector", DataType.FLOAT_VECTOR, dim=default_dim)

        index_params, _ = self.prepare_index_params(client)
        index_params.add_index("vector", metric_type="COSINE")

        self.create_collection(client, collection_name, schema=schema, index_params=index_params)

        rng = np.random.default_rng(seed=19530)
        rows = [
            {
                "id": i,
                "vector": list(rng.random((1, default_dim))[0]),
                "dynamic_field_1": f"dynamic_{i}",
                "dynamic_field_2": i * 10,
            }
            for i in range(100)
        ]
        self.insert(client, collection_name, rows)
        self.flush(client, collection_name)

        # Create snapshot and restore
        self.create_snapshot(client, snapshot_name, collection_name)
        job_id, _ = self.restore_snapshot(client, snapshot_name, collection_name, restored_collection_name)
        wait_for_restore_complete(self, client, job_id)

        # Verify dynamic field data
        self.load_collection(client, restored_collection_name)
        res, _ = self.query(
            client, restored_collection_name, filter="id == 0", output_fields=["dynamic_field_1", "dynamic_field_2"]
        )
        assert res[0]["dynamic_field_1"] == "dynamic_0"
        assert res[0]["dynamic_field_2"] == 0

        # Cleanup
        self.drop_snapshot(client, snapshot_name, collection_name)
        self.drop_collection(client, restored_collection_name)


class TestMilvusClientSnapshotPartition(TestMilvusClientSnapshotBase):
    """Test snapshot with partitions - L2"""

    @pytest.mark.tags(CaseLabel.L2)
    def test_snapshot_with_multiple_partitions(self):
        """
        target: test snapshot with multiple partitions
        method: create collection with multiple partitions, snapshot and restore
        expected: all partitions and data should be preserved
        """
        client = self._client()
        collection_name = cf.gen_collection_name_by_testcase_name()
        snapshot_name = cf.gen_unique_str(prefix)
        restored_collection_name = cf.gen_unique_str(prefix + "_restored")

        # Create collection
        self.create_collection(client, collection_name, default_dim)

        # Create partitions
        partition_names = [f"partition_{i}" for i in range(3)]
        for p_name in partition_names:
            self.create_partition(client, collection_name, p_name)

        # Insert data into each partition
        rng = np.random.default_rng(seed=19530)
        for p_name in partition_names:
            rows = [
                {
                    default_primary_key_field_name: i + partition_names.index(p_name) * 100,
                    default_vector_field_name: list(rng.random((1, default_dim))[0]),
                }
                for i in range(100)
            ]
            self.insert(client, collection_name, rows, partition_name=p_name)
        self.flush(client, collection_name)

        # Create snapshot and restore
        self.create_snapshot(client, snapshot_name, collection_name)
        job_id, _ = self.restore_snapshot(client, snapshot_name, collection_name, restored_collection_name)
        wait_for_restore_complete(self, client, job_id)

        # Verify partitions are preserved
        partitions, _ = self.list_partitions(client, restored_collection_name)
        for p_name in partition_names:
            assert p_name in partitions, f"Partition {p_name} not found"

        # Verify data in each partition
        self.load_collection(client, restored_collection_name)
        for p_name in partition_names:
            res, _ = self.query(
                client, restored_collection_name, filter="id >= 0", partition_names=[p_name], output_fields=["count(*)"]
            )
            assert res[0]["count(*)"] == 100, f"Partition {p_name} should have 100 rows"

        # Cleanup
        self.drop_snapshot(client, snapshot_name, collection_name)
        self.drop_collection(client, restored_collection_name)

    @pytest.mark.tags(CaseLabel.L2)
    def test_snapshot_restore_after_drop_partition(self):
        """
        target: test restore snapshot after dropping a partition
        method: create snapshot, drop partition, restore
        expected: all original partitions should be restored
        """
        client = self._client()
        collection_name = cf.gen_collection_name_by_testcase_name()
        snapshot_name = cf.gen_unique_str(prefix)
        restored_collection_name = cf.gen_unique_str(prefix + "_restored")

        # Create collection with partition
        self.create_collection(client, collection_name, default_dim)
        partition_name = "test_partition"
        self.create_partition(client, collection_name, partition_name)

        rng = np.random.default_rng(seed=19530)
        rows = [
            {
                default_primary_key_field_name: i,
                default_vector_field_name: list(rng.random((1, default_dim))[0]),
            }
            for i in range(100)
        ]
        self.insert(client, collection_name, rows, partition_name=partition_name)
        self.flush(client, collection_name)

        # Create snapshot
        self.create_snapshot(client, snapshot_name, collection_name)

        # Drop partition
        self.release_collection(client, collection_name)
        self.drop_partition(client, collection_name, partition_name)

        # Restore snapshot
        job_id, _ = self.restore_snapshot(client, snapshot_name, collection_name, restored_collection_name)
        wait_for_restore_complete(self, client, job_id)

        # Verify partition is restored
        partitions, _ = self.list_partitions(client, restored_collection_name)
        assert partition_name in partitions

        # Verify data
        self.load_collection(client, restored_collection_name)
        res, _ = self.query(
            client,
            restored_collection_name,
            filter="id >= 0",
            partition_names=[partition_name],
            output_fields=["count(*)"],
        )
        assert res[0]["count(*)"] == 100

        # Cleanup
        self.drop_snapshot(client, snapshot_name, collection_name)
        self.drop_collection(client, restored_collection_name)


class TestMilvusClientSnapshotDataOperations(TestMilvusClientSnapshotBase):
    """Test snapshot with data operations - L2"""

    @pytest.mark.tags(CaseLabel.L2)
    def test_snapshot_after_delete(self):
        """
        target: test snapshot after delete operations
        method: insert -> delete -> snapshot -> restore
        expected: restored data should reflect delete operations
        """
        client = self._client()
        collection_name = cf.gen_collection_name_by_testcase_name()
        snapshot_name = cf.gen_unique_str(prefix)
        restored_collection_name = cf.gen_unique_str(prefix + "_restored")

        # Create and insert data
        self.create_collection(client, collection_name, default_dim)
        rng = np.random.default_rng(seed=19530)
        rows = [
            {
                default_primary_key_field_name: i,
                default_vector_field_name: list(rng.random((1, default_dim))[0]),
            }
            for i in range(100)
        ]
        self.insert(client, collection_name, rows)
        self.flush(client, collection_name)

        # Delete some data
        self.load_collection(client, collection_name)
        self.delete(client, collection_name, filter="id < 50")
        self.flush(client, collection_name)

        # Create snapshot (should have 50 rows)
        self.create_snapshot(client, snapshot_name, collection_name)

        # Restore
        job_id, _ = self.restore_snapshot(client, snapshot_name, collection_name, restored_collection_name)
        wait_for_restore_complete(self, client, job_id)

        # Verify only 50 rows remain
        self.load_collection(client, restored_collection_name)
        res, _ = self.query(client, restored_collection_name, filter="id >= 0", output_fields=["count(*)"])
        assert res[0]["count(*)"] == 50

        # Cleanup
        self.drop_snapshot(client, snapshot_name, collection_name)
        self.drop_collection(client, restored_collection_name)

    @pytest.mark.tags(CaseLabel.L2)
    def test_snapshot_point_in_time(self):
        """
        target: test snapshot captures point-in-time state
        method: snapshot -> insert more data -> restore
        expected: restored data should only contain data at snapshot time
        """
        client = self._client()
        collection_name = cf.gen_collection_name_by_testcase_name()
        snapshot_name = cf.gen_unique_str(prefix)
        restored_collection_name = cf.gen_unique_str(prefix + "_restored")

        # Create and insert initial data
        self.create_collection(client, collection_name, default_dim)
        rng = np.random.default_rng(seed=19530)
        rows = [
            {
                default_primary_key_field_name: i,
                default_vector_field_name: list(rng.random((1, default_dim))[0]),
            }
            for i in range(100)
        ]
        self.insert(client, collection_name, rows)
        self.flush(client, collection_name)

        # Create snapshot (100 rows)
        self.create_snapshot(client, snapshot_name, collection_name)

        # Insert more data after snapshot
        more_rows = [
            {
                default_primary_key_field_name: i + 100,
                default_vector_field_name: list(rng.random((1, default_dim))[0]),
            }
            for i in range(50)
        ]
        self.insert(client, collection_name, more_rows)
        self.flush(client, collection_name)

        # Verify source collection has 150 rows
        self.load_collection(client, collection_name)
        res, _ = self.query(client, collection_name, filter="id >= 0", output_fields=["count(*)"])
        assert res[0]["count(*)"] == 150

        # Restore snapshot
        job_id, _ = self.restore_snapshot(client, snapshot_name, collection_name, restored_collection_name)
        wait_for_restore_complete(self, client, job_id)

        # Restored collection should only have 100 rows (point-in-time)
        self.load_collection(client, restored_collection_name)
        res, _ = self.query(client, restored_collection_name, filter="id >= 0", output_fields=["count(*)"])
        assert res[0]["count(*)"] == 100

        # Cleanup
        self.drop_snapshot(client, snapshot_name, collection_name)
        self.drop_collection(client, restored_collection_name)

    @pytest.mark.tags(CaseLabel.L0)
    def test_snapshot_includes_growing_segment_without_flush(self):
        """
        target: capture growing data without a separate client Flush
        method: flush a baseline, insert more rows, create snapshot, then insert again
        expected: restore includes both pre-snapshot batches and excludes later writes
        """
        client = self._client()
        collection_name = cf.gen_collection_name_by_testcase_name()
        snapshot_name = cf.gen_unique_str(prefix)
        restored_collection_name = cf.gen_unique_str(prefix + "_restored")

        # Create collection
        self.create_collection(client, collection_name, default_dim)
        rng = np.random.default_rng(seed=19530)

        # First batch: insert and flush (this data should be in snapshot)
        flushed_rows = [
            {
                default_primary_key_field_name: i,
                default_vector_field_name: list(rng.random((1, default_dim))[0]),
            }
            for i in range(100)
        ]
        self.insert(client, collection_name, flushed_rows)
        self.flush(client, collection_name)
        log.info("Inserted and flushed 100 rows")

        # Second batch: insert WITHOUT flush (growing segment, data in buffer)
        unflushed_rows = [
            {
                default_primary_key_field_name: i + 100,
                default_vector_field_name: list(rng.random((1, default_dim))[0]),
            }
            for i in range(50)
        ]
        self.insert(client, collection_name, unflushed_rows)
        # No explicit Flush: CreateSnapshot must persist this batch itself.
        log.info("Inserted 50 rows WITHOUT flush (growing segment)")

        # Verify source collection can query all 150 rows (growing + flushed)
        self.load_collection(client, collection_name)
        res, _ = self.query(client, collection_name, filter="id >= 0", output_fields=["count(*)"])
        source_count = res[0]["count(*)"]
        log.info(f"Source collection total rows (flushed + growing): {source_count}")
        assert source_count == 150, f"Source should have 150 rows, got {source_count}"

        # CreateSnapshot waits for L1/L0 persistence through its WAL boundary.
        self.create_snapshot(client, snapshot_name, collection_name)
        log.info("Created snapshot including all 150 pre-snapshot rows")

        # A later write must stay outside the snapshot even when it is visible
        # in the source before restore.
        self.insert(
            client,
            collection_name,
            [
                {
                    default_primary_key_field_name: 150,
                    default_vector_field_name: list(rng.random((1, default_dim))[0]),
                }
            ],
        )
        res, _ = self.query(
            client, collection_name, filter="id >= 0", output_fields=["count(*)"], consistency_level="Strong"
        )
        assert res[0]["count(*)"] == 151

        # Restore snapshot to new collection
        job_id, _ = self.restore_snapshot(client, snapshot_name, collection_name, restored_collection_name)
        wait_for_restore_complete(self, client, job_id)

        # Verify restored collection data count
        self.load_collection(client, restored_collection_name)
        res, _ = self.query(client, restored_collection_name, filter="id >= 0", output_fields=["count(*)"])
        restored_count = res[0]["count(*)"]
        log.info(f"Restored collection rows: {restored_count}")

        assert restored_count == 150, (
            f"Expected all 150 pre-snapshot rows, got {restored_count}. "
            "CreateSnapshot must include data without a separate client Flush."
        )
        res, _ = self.query(client, restored_collection_name, filter="id >= 0", output_fields=["id"], limit=200)
        assert {row["id"] for row in res} == set(range(150)), (
            "Snapshot must include the previously growing rows 100-149 and exclude the later row 150"
        )

        # Cleanup
        self.drop_snapshot(client, snapshot_name, collection_name)
        self.drop_collection(client, restored_collection_name)

    @staticmethod
    def _l0_multi_partition_fixture_ready(metadata, data, deletes):
        """Verify the source snapshot captured all 315 raw rows and both L0 delete scopes by channel."""
        partitions = {name: int(pid) for name, pid in metadata["collection"]["partitions"].items()}
        assert set(partitions) == {"_default", "part_a", "part_b"}, partitions
        assert len(set(partitions.values())) == 3 and all(pid > 0 for pid in partitions.values())

        counts = {
            name: sum(int(seg["num_of_rows"]) for seg in data if int(seg["partition_id"]) == pid)
            for name, pid in partitions.items()
        }
        channels = {
            name: {seg["channel_name"] for seg in data if int(seg["partition_id"]) == pid}
            for name, pid in partitions.items()
        }
        common_channels = channels["_default"]
        if (
            counts != {"_default": 100, "part_a": 115, "part_b": 100}
            or sum(counts.values()) != 315
            or len(common_channels) != 2
            or any(chs != common_channels for chs in channels.values())
        ):
            return False

        part_a_pid = partitions["part_a"]
        expected_part_a_pks = {50, *range(100, 140)}
        expected_coll_pks = {*range(0, 30), *range(200, 250)}
        part_a_by_channel = {}
        coll_by_channel = {}
        for (channel, pid), records in deletes.items():
            if not records:
                continue
            pks = {pk for pk, _ in records}
            if pid == part_a_pid:
                part_a_by_channel[channel] = pks
            elif pid == -1:
                coll_by_channel[channel] = pks
            else:
                return False

        if set(part_a_by_channel) != common_channels:
            return False
        if set(coll_by_channel) != common_channels:
            return False

        # Each PK routes to one vchannel; channel-scoped delete sets must be disjoint and complete.
        part_a_union = set().union(*part_a_by_channel.values())
        coll_union = set().union(*coll_by_channel.values())
        if sum(len(pks) for pks in part_a_by_channel.values()) != len(part_a_union):
            return False
        if sum(len(pks) for pks in coll_by_channel.values()) != len(coll_union):
            return False
        return part_a_union == expected_part_a_pks and coll_union == expected_coll_pks

    @pytest.mark.tags(CaseLabel.L2)
    def test_snapshot_restore_multi_partition_l0_deletes_and_reinsert(self, minio_host, minio_bucket):
        """
        target: verify snapshot restore materializes both partition-scoped and collection-scoped L0 deletes
                across multiple partitions and preserves higher-timestamp re-inserts
        method: flush rows into _default, part_a, part_b across 2 shards -> perform partition-scoped delete in
                part_a, collection-scoped delete spanning _default and part_b, and re-insert a subset of deleted
                PKs into part_a without compaction -> snapshot -> confirm source snapshot captured 315 raw rows
                and both L0 delete scopes by channel -> restore -> drop source -> verify each partition
        expected: every partition in the restored collection has exact surviving and re-inserted rows
        """
        from common.snapshot_import_common import read_snapshot_partition_inventory

        client = self._client()
        collection_name = cf.gen_collection_name_by_testcase_name()
        snapshot_name = cf.gen_unique_str(prefix)
        restored_collection_name = cf.gen_unique_str(prefix + "_restored")
        minio_cfg = etc.get_minio_config(minio_host, minio_bucket)
        store = etc.new_minio_client(minio_cfg)
        bucket = minio_cfg["bucket"]

        schema, _ = self.create_schema(client, enable_dynamic_field=False, auto_id=False)
        schema.add_field("id", DataType.INT64, is_primary=True)
        schema.add_field("vector", DataType.FLOAT_VECTOR, dim=default_dim)
        schema.add_field("version", DataType.INT64)

        index_params, _ = self.prepare_index_params(client)
        index_params.add_index("vector", index_type="FLAT", metric_type="L2")

        snapshot_created = False
        restored_created = False
        try:
            rng = np.random.default_rng(seed=56344)

            def make_rows(ids, version):
                return [
                    {
                        "id": pk,
                        "vector": rng.normal(size=default_dim).astype(np.float32).tolist(),
                        "version": version,
                    }
                    for pk in ids
                ]

            evidence = ""
            for attempt in range(1, 4):
                self.create_collection(client, collection_name, schema=schema, index_params=index_params, num_shards=2)
                self.create_partition(client, collection_name, "part_a")
                self.create_partition(client, collection_name, "part_b")

                self.insert(client, collection_name, make_rows(range(0, 100), 1))
                self.insert(client, collection_name, make_rows(range(100, 200), 1), partition_name="part_a")
                self.insert(client, collection_name, make_rows(range(200, 300), 1), partition_name="part_b")
                self.flush(client, collection_name)

                # Partition-scoped L0 delete in part_a (delete 100..139 plus PK 50, which exists only in
                # _default so ignoring partition_name would erroneously remove PK 50 from _default).
                self.delete(client, collection_name, ids=[50] + list(range(100, 140)), partition_name="part_a")
                # Collection-scoped L0 delete spanning _default (0..29) and part_b (200..249).
                self.delete(client, collection_name, ids=list(range(0, 30)) + list(range(200, 250)))
                # Re-insert PKs 100..114 into part_a with version=2 (newer timestamp than the L0 delete).
                self.insert(client, collection_name, make_rows(range(100, 115), 2), partition_name="part_a")

                self.create_snapshot(client, snapshot_name, collection_name, compaction_protection_seconds=3600)
                snapshot_created = True
                snap_info, _ = self.describe_snapshot(client, snapshot_name, collection_name)
                metadata, data, deletes, _ = read_snapshot_partition_inventory(
                    store,
                    bucket,
                    snap_info.s3_location,
                    case_id="L0-MULTI-PARTITION",
                    allow_empty=True,
                )
                evidence = (
                    f"attempt={attempt}, raw_rows={sum(int(seg['num_of_rows']) for seg in data)}, "
                    f"deletes={ {k: len(v) for k, v in deletes.items()} }"
                )
                if self._l0_multi_partition_fixture_ready(metadata, data, deletes):
                    log.info(f"Multi-partition L0 snapshot fixture captured: {evidence}")
                    break
                log.warning(f"Multi-partition L0 snapshot fixture incomplete, retrying: {evidence}")
                self.drop_snapshot(client, snapshot_name, collection_name)
                snapshot_created = False
                self.drop_collection(client, collection_name)
            else:
                pytest.fail(f"Failed to capture both L0 delete scopes in source snapshot: {evidence}")

            job_id, _ = self.restore_snapshot(client, snapshot_name, collection_name, restored_collection_name)
            restored_created = True
            wait_for_restore_complete(self, client, job_id, timeout=120)

            self.drop_snapshot(client, snapshot_name, collection_name)
            snapshot_created = False
            self.drop_collection(client, collection_name)

            self.load_collection(client, restored_collection_name)

            expected_by_partition = {
                "_default": {pk: 1 for pk in range(30, 100)},
                "part_a": {**{pk: 2 for pk in range(100, 115)}, **{pk: 1 for pk in range(140, 200)}},
                "part_b": {pk: 1 for pk in range(250, 300)},
            }
            for part_name, expected in expected_by_partition.items():
                count_res, _ = self.query(
                    client,
                    restored_collection_name,
                    filter="",
                    output_fields=["count(*)"],
                    partition_names=[part_name],
                )
                assert count_res == [{"count(*)": len(expected)}], (
                    f"Partition {part_name} count(*) mismatch after L0 delete snapshot restore: "
                    f"expected {len(expected)}, got {count_res}"
                )
                rows, _ = self.query(
                    client,
                    restored_collection_name,
                    filter="id >= 0",
                    output_fields=["id", "version"],
                    partition_names=[part_name],
                    limit=500,
                )
                assert len(rows) == len(expected), (
                    f"Partition {part_name} row count mismatch (possible duplicate PKs): "
                    f"expected {len(expected)} rows, got {len(rows)} rows"
                )
                actual = {row["id"]: row["version"] for row in rows}
                assert actual == expected, (
                    f"Partition {part_name} mismatch after L0 delete snapshot restore: "
                    f"expected {len(expected)} rows, got {len(actual)} rows"
                )

            stale_v1_rows, _ = self.query(
                client,
                restored_collection_name,
                filter="id >= 100 and id < 115 and version == 1",
                output_fields=["id", "version"],
                partition_names=["part_a"],
                limit=100,
            )
            assert stale_v1_rows == [], (
                f"Expected old version=1 rows for reinserted PKs 100..114 to be deleted in part_a, got {stale_v1_rows}"
            )
        finally:
            if snapshot_created:
                self.drop_snapshot(client, snapshot_name, collection_name, check_task=CheckTasks.check_nothing)
            if restored_created:
                self.drop_collection(client, restored_collection_name, check_task=CheckTasks.check_nothing)


class TestMilvusClientSnapshotIndex(TestMilvusClientSnapshotBase):
    """Test snapshot with various index types - L2"""

    @pytest.mark.tags(CaseLabel.L2)
    def test_snapshot_with_hnsw_index(self):
        """
        target: test snapshot preserves HNSW index
        method: create collection with HNSW index, snapshot and restore
        expected: index type and parameters should be preserved
        """
        client = self._client()
        collection_name = cf.gen_collection_name_by_testcase_name()
        snapshot_name = cf.gen_unique_str(prefix)
        restored_collection_name = cf.gen_unique_str(prefix + "_restored")

        # Create collection with HNSW index
        schema, _ = self.create_schema(client, enable_dynamic_field=False, auto_id=False)
        schema.add_field("id", DataType.INT64, is_primary=True)
        schema.add_field("vector", DataType.FLOAT_VECTOR, dim=default_dim)

        index_params, _ = self.prepare_index_params(client)
        index_params.add_index(
            "vector", metric_type="COSINE", index_type="HNSW", params={"M": 16, "efConstruction": 200}
        )

        self.create_collection(client, collection_name, schema=schema, index_params=index_params)

        rng = np.random.default_rng(seed=19530)
        rows = [
            {
                "id": i,
                "vector": list(rng.random((1, default_dim))[0]),
            }
            for i in range(100)
        ]
        self.insert(client, collection_name, rows)
        self.flush(client, collection_name)

        # Create snapshot and restore
        self.create_snapshot(client, snapshot_name, collection_name)
        job_id, _ = self.restore_snapshot(client, snapshot_name, collection_name, restored_collection_name)
        wait_for_restore_complete(self, client, job_id)

        # Verify index is preserved
        indexes, _ = self.list_indexes(client, restored_collection_name)
        assert len(indexes) > 0

        # Verify search works
        self.load_collection(client, restored_collection_name)
        search_vectors = [list(rng.random((1, default_dim))[0])]
        res, _ = self.search(client, restored_collection_name, search_vectors, limit=10, output_fields=["id"])
        assert len(res[0]) == 10

        # Cleanup
        self.drop_snapshot(client, snapshot_name, collection_name)
        self.drop_collection(client, restored_collection_name)

    @pytest.mark.tags(CaseLabel.L2)
    def test_snapshot_restore_text_and_json_indexes_after_source_drop(self, minio_host, minio_bucket):
        """
        target: verify snapshot restore copies and rewrites Text Match, BM25, JSON Path, and JSON Flat indexes
        method: create collection with >1024 rows, enable_match VARCHAR + BM25 function, JSON Path (VARCHAR/DOUBLE)
                and JSON Flat (JSON) indexes -> flush -> snapshot -> restore -> drop source ->
                verify target snapshot manifest and physical index file ownership -> query and search
        expected: all indexes survive restore with target-owned physical index objects and queries match oracle
        """
        client = self._client()
        collection_name = cf.gen_collection_name_by_testcase_name()
        snapshot_name = cf.gen_unique_str(prefix)
        verify_snapshot_name = cf.gen_unique_str(prefix + "_verify_idx")
        restored_collection_name = cf.gen_unique_str(prefix + "_restored")

        nb = 1500
        schema, _ = self.create_schema(client, enable_dynamic_field=False, auto_id=False)
        schema.add_field("id", DataType.INT64, is_primary=True)
        schema.add_field("vector", DataType.FLOAT_VECTOR, dim=default_dim)
        schema.add_field("doc_text", DataType.VARCHAR, max_length=1024, enable_analyzer=True, enable_match=True)
        schema.add_field("sparse_bm25", DataType.SPARSE_FLOAT_VECTOR)
        schema.add_field("meta", DataType.JSON)
        schema.add_function(
            Function(
                name="doc_text_bm25",
                input_field_names=["doc_text"],
                output_field_names=["sparse_bm25"],
                function_type=FunctionType.BM25,
            )
        )

        index_params, _ = self.prepare_index_params(client)
        index_params.add_index("vector", index_type="IVF_FLAT", metric_type="L2", params={"nlist": 32})
        index_params.add_index("sparse_bm25", index_type="SPARSE_INVERTED_INDEX", metric_type="BM25")
        index_params.add_index(
            "meta",
            index_type="INVERTED",
            index_name="idx_meta_category",
            params={"json_cast_type": "VARCHAR", "json_path": 'meta["category"]'},
        )
        index_params.add_index(
            "meta",
            index_type="INVERTED",
            index_name="idx_meta_score",
            params={"json_cast_type": "DOUBLE", "json_path": 'meta["score"]'},
        )
        index_params.add_index(
            "meta",
            index_type="INVERTED",
            index_name="idx_meta_nested_flat",
            params={"json_cast_type": "JSON", "json_path": 'meta["nested"]'},
        )

        self.create_collection(client, collection_name, schema=schema, index_params=index_params, num_shards=1)

        snapshot_created = False
        verify_snapshot_created = False
        restored_created = False
        try:
            rng = np.random.default_rng(seed=56345)
            vectors = TestMilvusClientSnapshotDataIntegrity._gen_clustered_vectors(rng, nb, default_dim)
            categories = ["alpha", "beta", "gamma", "delta", "epsilon"]
            rows = []
            for i in range(nb):
                special_token = "quantumsnapshotneedle" if i % 50 == 7 else f"topic{i % 25}"
                rows.append(
                    {
                        "id": i,
                        "vector": vectors[i],
                        "doc_text": f"document {i} about {special_token} in category {categories[i % len(categories)]}",
                        "meta": {
                            "category": categories[i % len(categories)],
                            "score": float(i % 100),
                            "nested": {
                                "tag": "targetflattag" if i % 60 == 3 else f"tag{i % 10}",
                                "rank": i % 7,
                            },
                        },
                    }
                )
            self.insert(client, collection_name, rows)
            self.flush(client, collection_name)

            # Wait for all indexes to finish building on the flushed segment so snapshot copies index files.
            # Physical indexes must report indexed_rows == nb; JSON Flat (idx_meta_nested_flat) is logical-only.
            json_index_rows = {"idx_meta_category": nb, "idx_meta_score": nb, "idx_meta_nested_flat": None}
            definition_keys = ("field_name", "index_type", "json_path", "json_cast_type")
            source_json_index_defs = {}
            for idx_name, expected_rows in (("vector", nb), ("sparse_bm25", nb), *json_index_rows.items()):
                deadline = time.time() + 120
                last_info = None
                while time.time() < deadline:
                    idx_info, _ = self.describe_index(client, collection_name, idx_name)
                    last_info = idx_info
                    state = (idx_info or {}).get("state")
                    if state == "Failed":
                        pytest.fail(f"Index {idx_name} on {collection_name} failed to build: {idx_info}")
                    if state == "Finished" and idx_info.get("pending_index_rows", 1) == 0:
                        if expected_rows is None or (
                            idx_info.get("indexed_rows") == expected_rows
                            and idx_info.get("total_rows") == expected_rows
                        ):
                            break
                    time.sleep(1)
                else:
                    pytest.fail(
                        f"Index {idx_name} on {collection_name} did not become ready within 120s "
                        f"(expected_rows={expected_rows}): {last_info}"
                    )
                if idx_name in json_index_rows:
                    definition = {key: idx_info.get(key) for key in definition_keys}
                    assert all(definition.values()), f"Incomplete JSON index definition for {idx_name}: {definition}"
                    source_json_index_defs[idx_name] = definition

            source_desc, _ = self.describe_collection(client, collection_name)
            source_collection_id = source_desc["collection_id"]
            source_doc_text_field_id = next(f["field_id"] for f in source_desc["fields"] if f["name"] == "doc_text")

            minio_cfg = etc.get_minio_config(minio_host, minio_bucket)
            store = etc.new_minio_client(minio_cfg)
            expected_physical_indexes = ("vector", "sparse_bm25", "idx_meta_category", "idx_meta_score")

            # Confirm the source snapshot captures both the physical indexes and the prebuilt TEXT_MATCH
            # text_index.<field_id> entry before restoring (retry briefly in case text index stats lag).
            source_err = None
            for attempt in range(1, 4):
                self.create_snapshot(client, snapshot_name, collection_name)
                snapshot_created = True
                source_snap_info, _ = self.describe_snapshot(client, snapshot_name, collection_name)
                try:
                    self._verify_restored_index_ownership(
                        store=store,
                        bucket=minio_cfg["bucket"],
                        s3_location=source_snap_info.s3_location,
                        source_collection_id=None,
                        restored_collection_id=source_collection_id,
                        expected_physical_indexes=expected_physical_indexes,
                        expected_total_rows=nb,
                        expected_text_index_field_ids=(source_doc_text_field_id,),
                    )
                    break
                except AssertionError as exc:
                    source_err = exc
                    if attempt == 3:
                        raise
                    log.warning(f"Source snapshot attempt {attempt} missing prebuilt text index, retrying: {exc}")
                    self.drop_snapshot(client, snapshot_name, collection_name)
                    snapshot_created = False
                    time.sleep(2)
            else:
                raise AssertionError(source_err)

            job_id, _ = self.restore_snapshot(client, snapshot_name, collection_name, restored_collection_name)
            restored_created = True
            wait_for_restore_complete(self, client, job_id, timeout=120)

            # Drop source snapshot and collection so restored index reads cannot depend on source files.
            self.drop_snapshot(client, snapshot_name, collection_name)
            snapshot_created = False
            self.drop_collection(client, collection_name)

            restored_desc, _ = self.describe_collection(client, restored_collection_name)
            restored_collection_id = restored_desc["collection_id"]
            restored_doc_text_field_id = next(f["field_id"] for f in restored_desc["fields"] if f["name"] == "doc_text")

            restored_indexes, _ = self.list_indexes(client, restored_collection_name)
            for idx_name, source_def in source_json_index_defs.items():
                assert idx_name in restored_indexes, (
                    f"Expected JSON index {idx_name} in restored indexes {restored_indexes}"
                )
                restored_info, _ = self.describe_index(client, restored_collection_name, idx_name)
                restored_def = {key: restored_info.get(key) for key in definition_keys}
                assert restored_def == source_def, (
                    f"Restored JSON index {idx_name} definition mismatch: expected {source_def}, got {restored_def}"
                )

            # Capture a verification snapshot of the restored collection before loading and verify its target
            # manifest, nonempty physical index objects, and prebuilt text_index.<field_id> files belong to target.
            self.create_snapshot(client, verify_snapshot_name, restored_collection_name)
            verify_snapshot_created = True
            verify_snap_info, _ = self.describe_snapshot(client, verify_snapshot_name, restored_collection_name)
            self._verify_restored_index_ownership(
                store=store,
                bucket=minio_cfg["bucket"],
                s3_location=verify_snap_info.s3_location,
                source_collection_id=source_collection_id,
                restored_collection_id=restored_collection_id,
                expected_physical_indexes=expected_physical_indexes,
                expected_total_rows=nb,
                expected_text_index_field_ids=(restored_doc_text_field_id,),
            )
            self.drop_snapshot(client, verify_snapshot_name, restored_collection_name)
            verify_snapshot_created = False

            self.load_collection(client, restored_collection_name)

            # 1. Text Match query
            expected_text_ids = {i for i in range(nb) if i % 50 == 7}
            text_res, _ = self.query(
                client,
                restored_collection_name,
                filter='TEXT_MATCH(doc_text, "quantumsnapshotneedle")',
                output_fields=["id"],
                limit=200,
            )
            assert {r["id"] for r in text_res} == expected_text_ids

            # 2. BM25 search
            bm25_res, _ = self.search(
                client,
                restored_collection_name,
                data=["quantumsnapshotneedle"],
                anns_field="sparse_bm25",
                limit=10,
                output_fields=["id"],
            )
            bm25_hits = bm25_res[0]
            assert len(bm25_hits) == 10
            bm25_ids = [hit["id"] for hit in bm25_hits]
            assert len(set(bm25_ids)) == 10, f"Expected 10 distinct BM25 hit IDs, got {bm25_ids}"
            assert set(bm25_ids) <= expected_text_ids, f"Unexpected BM25 hit IDs: {bm25_ids}"
            bm25_scores = [hit["distance"] for hit in bm25_hits]
            assert all(math.isfinite(score) and score > 0 for score in bm25_scores), (
                f"Expected finite positive BM25 scores, got {bm25_scores}"
            )
            assert bm25_scores == sorted(bm25_scores, reverse=True), (
                f"Expected non-increasing BM25 scores, got {bm25_scores}"
            )

            # 3. JSON Path index filters (VARCHAR + DOUBLE)
            expected_path_ids = {i for i in range(nb) if categories[i % len(categories)] == "gamma" and (i % 100) >= 95}
            path_res, _ = self.query(
                client,
                restored_collection_name,
                filter='meta["category"] == "gamma" and meta["score"] >= 95',
                output_fields=["id"],
                limit=200,
            )
            assert {r["id"] for r in path_res} == expected_path_ids

            # 4. JSON Flat index filter on nested subtree
            expected_flat_ids = {i for i in range(nb) if i % 60 == 3}
            flat_res, _ = self.query(
                client,
                restored_collection_name,
                filter='meta["nested"]["tag"] == "targetflattag"',
                output_fields=["id"],
                limit=200,
            )
            assert {r["id"] for r in flat_res} == expected_flat_ids
        finally:
            if verify_snapshot_created:
                self.drop_snapshot(
                    client, verify_snapshot_name, restored_collection_name, check_task=CheckTasks.check_nothing
                )
            if snapshot_created:
                self.drop_snapshot(client, snapshot_name, collection_name, check_task=CheckTasks.check_nothing)
            if restored_created:
                self.drop_collection(client, restored_collection_name, check_task=CheckTasks.check_nothing)


class TestMilvusClientSnapshotDataIntegrity(TestMilvusClientSnapshotBase):
    """Test snapshot data integrity - verify actual data content, not just counts"""

    @pytest.mark.tags(CaseLabel.L2)
    def test_snapshot_vector_data_consistency(self):
        """
        target: verify vector data is exactly the same after restore
        method: compare vector values between original and restored collection
        expected: all vectors should be identical
        """
        client = self._client()
        collection_name = cf.gen_collection_name_by_testcase_name()
        snapshot_name = cf.gen_unique_str(prefix)
        restored_collection_name = cf.gen_unique_str(prefix + "_restored")

        # Create collection and insert data with known vectors
        self.create_collection(client, collection_name, default_dim)
        rng = np.random.default_rng(seed=12345)  # Fixed seed for reproducibility
        original_vectors = [list(rng.random(default_dim)) for _ in range(100)]
        rows = [
            {
                default_primary_key_field_name: i,
                default_vector_field_name: original_vectors[i],
            }
            for i in range(100)
        ]
        self.insert(client, collection_name, rows)
        self.flush(client, collection_name)

        # Create snapshot and restore
        self.create_snapshot(client, snapshot_name, collection_name)
        job_id, _ = self.restore_snapshot(client, snapshot_name, collection_name, restored_collection_name)
        wait_for_restore_complete(self, client, job_id)

        # Query all vectors from restored collection
        self.load_collection(client, restored_collection_name)
        res, _ = self.query(client, restored_collection_name, filter="id >= 0", output_fields=["id", "vector"])

        # Verify each vector is identical
        for row in res:
            original_vec = original_vectors[row["id"]]
            restored_vec = row["vector"]
            # Compare with tolerance for floating point
            for j in range(default_dim):
                assert abs(original_vec[j] - restored_vec[j]) < 1e-6, f"Vector mismatch at id={row['id']}, dim={j}"

        # Cleanup
        self.drop_snapshot(client, snapshot_name, collection_name)
        self.drop_collection(client, restored_collection_name)

    @pytest.mark.tags(CaseLabel.L2)
    def test_snapshot_search_recall_consistency(self):
        """
        target: verify search results are identical between original and restored
        method: run same search query on both collections, compare results
        expected: search results should be identical
        """
        client = self._client()
        collection_name = cf.gen_collection_name_by_testcase_name()
        snapshot_name = cf.gen_unique_str(prefix)
        restored_collection_name = cf.gen_unique_str(prefix + "_restored")

        # Create collection and insert data
        self.create_collection(client, collection_name, default_dim)
        rng = np.random.default_rng(seed=19530)
        rows = [
            {
                default_primary_key_field_name: i,
                default_vector_field_name: list(rng.random(default_dim)),
            }
            for i in range(1000)
        ]
        self.insert(client, collection_name, rows)
        self.flush(client, collection_name)
        self.load_collection(client, collection_name)

        # Search on original collection
        query_vectors = [list(rng.random(default_dim)) for _ in range(10)]
        original_results, _ = self.search(client, collection_name, query_vectors, limit=10, output_fields=["id"])

        # Create snapshot and restore
        self.create_snapshot(client, snapshot_name, collection_name)
        job_id, _ = self.restore_snapshot(client, snapshot_name, collection_name, restored_collection_name)
        wait_for_restore_complete(self, client, job_id)

        # Search on restored collection with same queries
        self.load_collection(client, restored_collection_name)
        restored_results, _ = self.search(
            client, restored_collection_name, query_vectors, limit=10, output_fields=["id"]
        )

        # Compare search results
        for i in range(len(query_vectors)):
            original_ids = [r["id"] for r in original_results[i]]
            restored_ids = [r["id"] for r in restored_results[i]]
            assert original_ids == restored_ids, (
                f"Search results mismatch for query {i}: original={original_ids}, restored={restored_ids}"
            )

        # Cleanup
        self.drop_snapshot(client, snapshot_name, collection_name)
        self.drop_collection(client, restored_collection_name)

    @pytest.mark.tags(CaseLabel.L2)
    def test_snapshot_scalar_data_consistency(self):
        """
        target: verify all scalar field values are preserved after restore
        method: create collection with various scalar types, compare values
        expected: all scalar values should be identical
        """
        client = self._client()
        collection_name = cf.gen_collection_name_by_testcase_name()
        snapshot_name = cf.gen_unique_str(prefix)
        restored_collection_name = cf.gen_unique_str(prefix + "_restored")

        # Create collection with multiple scalar fields
        schema, _ = self.create_schema(client, enable_dynamic_field=False, auto_id=False)
        schema.add_field("id", DataType.INT64, is_primary=True)
        schema.add_field("vector", DataType.FLOAT_VECTOR, dim=default_dim)
        schema.add_field("int_field", DataType.INT32)
        schema.add_field("float_field", DataType.FLOAT)
        schema.add_field("bool_field", DataType.BOOL)
        schema.add_field("varchar_field", DataType.VARCHAR, max_length=256)

        index_params, _ = self.prepare_index_params(client)
        index_params.add_index("vector", metric_type="COSINE")

        self.create_collection(client, collection_name, schema=schema, index_params=index_params)

        # Insert data with various values
        rng = np.random.default_rng(seed=19530)
        rows = [
            {
                "id": i,
                "vector": list(rng.random(default_dim)),
                "int_field": i * 10,
                "float_field": i * 0.5,
                "bool_field": i % 2 == 0,
                "varchar_field": f"string_value_{i}",
            }
            for i in range(100)
        ]
        self.insert(client, collection_name, rows)
        self.flush(client, collection_name)

        # Create snapshot and restore
        self.create_snapshot(client, snapshot_name, collection_name)
        job_id, _ = self.restore_snapshot(client, snapshot_name, collection_name, restored_collection_name)
        wait_for_restore_complete(self, client, job_id)

        # Query and verify all scalar values
        self.load_collection(client, restored_collection_name)
        res, _ = self.query(
            client,
            restored_collection_name,
            filter="id >= 0",
            output_fields=["id", "int_field", "float_field", "bool_field", "varchar_field"],
        )

        for row in res:
            i = row["id"]
            assert row["int_field"] == i * 10, f"int_field mismatch at id={i}"
            assert abs(row["float_field"] - i * 0.5) < 1e-6, f"float_field mismatch at id={i}"
            assert row["bool_field"] == (i % 2 == 0), f"bool_field mismatch at id={i}"
            assert row["varchar_field"] == f"string_value_{i}", f"varchar_field mismatch at id={i}"

        # Cleanup
        self.drop_snapshot(client, snapshot_name, collection_name)
        self.drop_collection(client, restored_collection_name)

    @staticmethod
    def _management_base_url():
        """Resolve Proxy management HTTP base URL (defaults to port 9091 on Milvus host)."""
        override = os.getenv("MILVUS_MANAGEMENT_URL", "").strip()
        if override:
            return override.rstrip("/")
        uri = getattr(cf.param_info, "param_uri", "") or ""
        parsed = urlparse(uri) if uri else None
        host = (parsed.hostname if parsed and parsed.hostname else None) or cf.param_info.param_host or "localhost"
        port = os.getenv("MILVUS_MANAGEMENT_PORT", "9091").strip() or "9091"
        return f"http://{host}:{port}"

    @staticmethod
    def _management_auth():
        """Build HTTP Basic Auth tuple for Proxy management endpoints when credentials exist."""
        token = getattr(cf.param_info, "param_token", "") or ""
        if ":" in token:
            user, password = token.split(":", 1)
            if user and password:
                return (user, password)
        user = getattr(cf.param_info, "param_user", "") or ""
        password = getattr(cf.param_info, "param_password", "") or ""
        if user and password:
            return (user, password)
        return None

    @classmethod
    def _fetch_datacoord_json(cls, path, params=None, timeout=15, base_url=None):
        """Send an authenticated management GET request and return decoded JSON."""
        url = f"{base_url or cls._management_base_url()}{path}"
        headers = {"X-Milvus-Admin-Request": "true"}
        resp = requests.get(
            url,
            params=params,
            headers=headers,
            auth=cls._management_auth(),
            timeout=timeout,
        )
        assert resp.status_code == 200, f"Management API {url} returned HTTP {resp.status_code}: {resp.text[:500]}"
        return resp.json()

    @classmethod
    def _wait_for_datacoord_flushed_segments(cls, collection_id, expected_rows, timeout=30):
        """Poll DataCoord /api/v1/_dc/segments?in=dc until active flushed segments cover expected_rows.

        ``in=dc`` is passed explicitly because ``getDataComponentMetrics`` drops
        handler-level customParams, so DataCoord routes to ``GetSegmentsMetrics``
        (which reports ``mem_size = SegmentInfo.GetSegmentSize()``) only when
        ``in=dc`` is present in the query string.
        """
        deadline = time.monotonic() + timeout
        last_segments = []
        while (remaining := deadline - time.monotonic()) > 0:
            payload = cls._fetch_datacoord_json(
                "/api/v1/_dc/segments",
                params={"in": "dc", "collection_id": str(collection_id)},
                timeout=min(15, remaining),
            )
            assert isinstance(payload, list), f"Unexpected /_dc/segments payload: {payload!r}"
            flushed = [
                seg
                for seg in payload
                if int(seg.get("collection_id", 0)) == int(collection_id)
                and seg.get("state") == "Flushed"
                and not seg.get("compacted", False)
                and not seg.get("is_importing", False)
                and seg.get("level") != "L0"
                and int(seg.get("num_of_rows", 0)) > 0
            ]
            last_segments = flushed
            if sum(int(seg.get("num_of_rows", 0)) for seg in flushed) == expected_rows:
                return flushed
            time.sleep(min(1, max(0, deadline - time.monotonic())))
        raise AssertionError(
            f"DataCoord flushed segments for collection_id={collection_id} did not reach "
            f"{expected_rows} rows within {timeout}s; last_segments={last_segments}"
        )

    @classmethod
    def _get_datacoord_index_id(cls, collection_id, index_name):
        """Return the active DataCoord index_id for (collection_id, index_name)."""
        payload = cls._fetch_datacoord_json("/api/v1/_index/list", params={"collection_id": str(collection_id)})
        assert isinstance(payload, list), f"Unexpected /_index/list payload: {payload!r}"
        matches = [
            idx
            for idx in payload
            if int(idx.get("collection_id", 0)) == int(collection_id)
            and idx.get("name") == index_name
            and not idx.get("is_deleted", False)
        ]
        assert len(matches) == 1, (
            f"Expected exactly 1 active index named {index_name!r} for collection_id={collection_id}, "
            f"got {matches} (all={payload})"
        )
        return int(matches[0]["index_id"])

    @classmethod
    def _get_datacoord_build_index_tasks(cls, collection_id, index_id=None, timeout=15):
        """Return DataCoord build_index task stats filtered to collection_id (and optional index_id)."""
        payload = cls._fetch_datacoord_json("/api/v1/_dc/tasks/build_index", timeout=timeout)
        assert isinstance(payload, list), f"Unexpected /_dc/tasks/build_index payload: {payload!r}"
        return [
            task
            for task in payload
            if int(task.get("collection_id", 0)) == int(collection_id)
            and (index_id is None or int(task.get("index_id", 0)) == int(index_id))
        ]

    @classmethod
    def _index_build_threshold(cls, client):
        key = "indexCoord.segment.minSegmentNumRowsToEnableIndex"
        mode = client.get_server_version(detail=True)["deploy_mode"]
        if mode == "STANDALONE":
            configs = cls._fetch_datacoord_json("/api/v1/_cluster/configs")
            value = configs.get(key.lower().replace(".", ""), configs.get(key.lower()))
            assert value is not None, f"Missing {key} in standalone configuration"
            return int(str(value).split("[", 1)[0])

        assert mode in ("DISTRIBUTED", "CLUSTER"), f"Unexpected deploy mode: {mode}"
        endpoint = os.getenv("MILVUS_MIXCOORD_MANAGEMENT_URL", "").strip().rstrip("/")
        if not endpoint:
            # DataCoord runs inside MixCoord. Its advertised address uses the gRPC port.
            nodes = cls._fetch_datacoord_json("/api/v1/_cluster/info")["nodes_info"]
            coords = [node["infos"] for node in nodes if node["infos"]["type"] == "datacoord"]
            assert len(coords) == 1, "Expected one DataCoord or MILVUS_MIXCOORD_MANAGEMENT_URL"
            host = urlparse("//" + coords[0]["hardware_infos"]["ip"]).hostname
            assert host, "Missing DataCoord host"
            endpoint = f"http://[{host}]:9091" if ":" in host else f"http://{host}:9091"
        response = cls._fetch_datacoord_json("/management/config/get", params={"keys": key}, base_url=endpoint)
        (entry,) = response["configs"]
        assert entry["key"] == key and "value" in entry and not entry.get("error"), entry
        return int(entry["value"])

    @classmethod
    def _assert_nullable_index_builds(
        cls, collection_id, index_id, field_id, stats, threshold, refresh_stats, timeout=120
    ):
        """Wait for current workers, since DescribeIndex may count indexed ancestors after compaction."""
        expected_rows = sum(item["num_of_rows"] for item in stats)
        deadline = time.monotonic() + timeout
        tasks, eligible, finished = [], set(), set()
        while (remaining := deadline - time.monotonic()) > 0:
            # Read segments after tasks so a completed ancestor cannot satisfy a replacement's build.
            tasks = cls._get_datacoord_build_index_tasks(collection_id, index_id=index_id, timeout=min(15, remaining))
            segments = cls._wait_for_datacoord_flushed_segments(
                collection_id, expected_rows, timeout=min(30, deadline - time.monotonic())
            )
            rows = {int(seg["segment_id"]): int(seg["num_of_rows"]) for seg in segments}
            if rows.keys() != {item["segment_id"] for item in stats}:
                stats = refresh_stats()
            # Compaction can also race the verification snapshot. Retry until both inventories agree.
            if rows.keys() == {item["segment_id"] for item in stats}:
                eligible = set()
                for item in stats:
                    seg_id = item["segment_id"]
                    assert item["num_of_rows"] == rows[seg_id], item
                    assert field_id in item["null_counts"], item
                    if rows[seg_id] - item["null_counts"][field_id] >= threshold:
                        eligible.add(seg_id)
                finished = {
                    int(task["segment_id"])
                    for task in tasks
                    if int(task.get("segment_id", 0)) in eligible
                    and task.get("index_state") == "Finished"
                    and "fake finished" not in (task.get("fail_reason") or "").lower()
                    and int(task.get("node_id", 0)) > 0
                    and int(task.get("index_size", 0)) > 0
                }
                if eligible and finished == eligible:
                    return
            time.sleep(min(1, max(0, deadline - time.monotonic())))
        raise AssertionError(
            f"No complete set of Finished worker builds with nonzero bytes for nullable index {index_id} "
            f"within {timeout}s: threshold={threshold}, eligible={eligible}, finished={finished}, stats={stats}, tasks={tasks}"
        )

    @staticmethod
    def _decode_segment_statistics_proto(data):
        """Decode insert_binlog_size (field 1) and null_counts (field 13) from datapb.Statistics wire bytes."""

        def read_varint(buf, pos):
            shift = 0
            result = 0
            while True:
                b = buf[pos]
                pos += 1
                result |= (b & 0x7F) << shift
                if not (b & 0x80):
                    return result, pos
                shift += 7

        def decode_map_entry(entry_buf):
            key = 0
            val = 0
            p = 0
            n = len(entry_buf)
            while p < n:
                tag, p = read_varint(entry_buf, p)
                field_no, wire_type = tag >> 3, tag & 0x7
                if wire_type == 0:
                    v, p = read_varint(entry_buf, p)
                    if field_no == 1:
                        key = v
                    elif field_no == 2:
                        val = v
                elif wire_type == 1:
                    p += 8
                elif wire_type == 2:
                    length, p = read_varint(entry_buf, p)
                    p += length
                elif wire_type == 5:
                    p += 4
                else:
                    raise ValueError(f"Unsupported protobuf wire type {wire_type} in map entry")
            return key, val

        insert_binlog_size = 0
        null_counts = {}
        pos = 0
        end = len(data)
        while pos < end:
            tag, pos = read_varint(data, pos)
            field_no, wire_type = tag >> 3, tag & 0x7
            if wire_type == 0:
                val, pos = read_varint(data, pos)
                if field_no == 1:
                    insert_binlog_size = val
            elif wire_type == 1:
                pos += 8
            elif wire_type == 2:
                length, pos = read_varint(data, pos)
                chunk = data[pos : pos + length]
                pos += length
                if field_no == 13:
                    k, v = decode_map_entry(chunk)
                    null_counts[k] = v
            elif wire_type == 5:
                pos += 4
            else:
                raise ValueError(f"Unsupported protobuf wire type {wire_type} in datapb.Statistics")
        return {"insert_binlog_size": insert_binlog_size, "null_counts": null_counts}

    @classmethod
    def _read_snapshot_segment_statistics(cls, store, bucket, s3_location):
        """Read persisted datapb.Statistics and storage metadata from each L1 segment manifest in a snapshot bundle."""
        import fastavro

        metadata_key = cls._snapshot_uri_object_key(s3_location, bucket)
        metadata = json.loads(cls._read_minio_bytes(store, bucket, metadata_key))
        manifest_list = metadata.get("manifest_list") or []
        assert manifest_list, f"Snapshot metadata {metadata_key} has no segment manifests: {metadata}"
        has_packed_manifest = {}
        for item in metadata.get("storagev2_manifest_list") or []:
            seg_id = int(item["segment_id"])
            assert seg_id not in has_packed_manifest, f"Duplicate storage manifest mapping for segment {seg_id}"
            manifest_ref = json.loads(item["manifest"])
            has_packed_manifest[seg_id] = bool(manifest_ref.get("base_path")) and int(manifest_ref.get("ver", 0)) > 0

        stats_records = []
        for raw_path in manifest_list:
            manifest_key = cls._snapshot_uri_object_key(raw_path, bucket)
            avro_bytes = cls._read_minio_bytes(store, bucket, manifest_key)
            records = list(fastavro.reader(io.BytesIO(avro_bytes)))
            assert len(records) == 1, f"Expected 1 record in snapshot manifest {manifest_key}, got {len(records)}"
            rec = records[0]
            if int(rec.get("segment_level", 0)) == 1 or int(rec.get("num_of_rows", 0)) <= 0:
                continue
            stats_bytes = rec.get("stats")
            assert stats_bytes, f"Segment {rec.get('segment_id')} snapshot manifest has empty stats: {rec}"
            seg_id = int(rec["segment_id"])
            stats_records.append(
                {
                    "segment_id": seg_id,
                    "num_of_rows": int(rec["num_of_rows"]),
                    "storage_version": int(rec.get("storage_version", 0)),
                    "binlog_files": rec.get("binlog_files") or [],
                    "has_packed_manifest": has_packed_manifest.get(seg_id, False),
                    **cls._decode_segment_statistics_proto(stats_bytes),
                }
            )
        assert stats_records, f"No L1 data segment manifests found in snapshot {metadata_key}"
        return stats_records

    @classmethod
    def _verify_restored_lob_manifests(
        cls,
        store,
        bucket,
        s3_location,
        source_collection_id,
        restored_collection_id,
        field_id,
        expected_total_rows=None,
    ):
        """Verify Storage V3 segment manifests published by a verification snapshot reference target-owned LOBs."""
        import fastavro
        from common.snapshot_import_common import snapshot_manifest_versions

        metadata_key = cls._snapshot_uri_object_key(s3_location, bucket)
        anchor = re.fullmatch(r"(?:(.*)/)?snapshots/[0-9]+/metadata/[0-9]+\.json", metadata_key)
        assert anchor, f"Unexpected snapshot metadata key format: {metadata_key}"
        root = anchor.group(1) or ""
        metadata = json.loads(cls._read_minio_bytes(store, bucket, metadata_key))
        manifest_list = metadata.get("manifest_list") or []
        assert manifest_list, f"Snapshot {metadata_key} has no segment manifests: {metadata}"

        packed_manifests = snapshot_manifest_versions(metadata)
        assert packed_manifests, f"Snapshot {metadata_key} has no storagev2_manifest_list entries: {metadata}"

        data_segments = []
        for raw_path in manifest_list:
            seg_key = cls._snapshot_uri_object_key(raw_path, bucket)
            seg_records = list(fastavro.reader(io.BytesIO(cls._read_minio_bytes(store, bucket, seg_key))))
            assert len(seg_records) == 1, f"Expected 1 record in {seg_key}, got {len(seg_records)}"
            rec = seg_records[0]
            if int(rec.get("segment_level", 0)) == 1 or int(rec.get("num_of_rows", 0)) <= 0:
                continue
            data_segments.append(rec)
        assert data_segments, f"No L1 data segments in snapshot {metadata_key}"
        data_seg_ids = {int(seg["segment_id"]) for seg in data_segments}
        assert len(data_seg_ids) == len(data_segments), f"Duplicate segment IDs in snapshot {metadata_key}"
        if metadata.get("segment_ids") is not None:
            assert data_seg_ids <= {int(seg_id) for seg_id in metadata["segment_ids"]}, (
                f"Data segment IDs {sorted(data_seg_ids)} missing from metadata.segment_ids={metadata['segment_ids']}"
            )
        assert set(packed_manifests) == data_seg_ids, (
            f"Snapshot {metadata_key} storagev2_manifest_list segment IDs {sorted(packed_manifests)} "
            f"!= data segment IDs {sorted(data_seg_ids)}"
        )
        if expected_total_rows is not None:
            assert sum(int(seg["num_of_rows"]) for seg in data_segments) == expected_total_rows, (
                f"Snapshot row count mismatch: expected {expected_total_rows}, got {data_segments}"
            )

        target_prefix = posixpath.join(root, f"insert_log/{restored_collection_id}") + "/"
        source_segment_marker = f"/insert_log/{source_collection_id}/"
        verified_lob_keys = set()
        for seg in sorted(data_segments, key=lambda s: int(s["segment_id"])):
            seg_id = int(seg["segment_id"])
            part_id = int(seg["partition_id"])
            raw_base_path, version = packed_manifests[seg_id]
            seg_base = cls._snapshot_uri_object_key(raw_base_path, bucket).rstrip("/")
            expected_base = posixpath.join(root, f"insert_log/{restored_collection_id}/{part_id}/{seg_id}")
            assert seg_base == expected_base, (
                f"Segment {seg_id} manifest base_path {seg_base!r} != expected {expected_base!r}"
            )
            manifest_key = f"{seg_base}/_metadata/manifest-{version}.avro"
            assert store.stat_object(bucket, manifest_key).size > 0, f"Empty packed manifest {manifest_key}"
            avro_bytes = cls._read_minio_bytes(store, bucket, manifest_key)
            records = list(fastavro.reader(io.BytesIO(avro_bytes)))
            assert len(records) == 1, f"Expected 1 record in {manifest_key}, got {len(records)}"
            lob_root = seg_base.rsplit("/", 1)[0] + "/lobs/"
            seen = set()
            for entry in records[0].get("lob_files") or []:
                assert int(entry["field_id"]) == int(field_id), (
                    f"Unexpected LOB field_id in {manifest_key}: expected {field_id}, got {entry}"
                )
                rel_or_abs = entry["path"]
                assert rel_or_abs and "://" not in rel_or_abs and ".." not in rel_or_abs.split("/"), (
                    f"Invalid LOB path in {manifest_key}: {entry}"
                )
                lob_key = rel_or_abs if rel_or_abs.startswith(lob_root) else lob_root + rel_or_abs
                assert lob_key.startswith(target_prefix), (
                    f"Restored LOB path {lob_key!r} is not owned by target prefix {target_prefix!r}"
                )
                assert source_segment_marker not in f"/{lob_key}", (
                    f"Restored LOB path {lob_key!r} still references source collection {source_collection_id}"
                )
                assert lob_key.startswith(f"{lob_root}{field_id}/_data/"), (
                    f"Restored LOB path {lob_key!r} is outside field {field_id} namespace under {lob_root!r}"
                )
                assert 0 < int(entry["valid_rows"]) <= int(entry["total_rows"]), (
                    f"Invalid LOB row counts in {manifest_key}: {entry}"
                )
                assert lob_key not in seen, f"Duplicate LOB registration in {manifest_key}: {lob_key}"
                seen.add(lob_key)
                stat = store.stat_object(bucket, lob_key)
                assert stat.size > 0, f"Target-owned LOB object {lob_key} is empty"
                verified_lob_keys.add(lob_key)

        assert verified_lob_keys, (
            f"Restored verification snapshot {metadata_key} registered no lob_files for field_id={field_id}: "
            f"{packed_manifests}"
        )
        return sorted(verified_lob_keys)

    @staticmethod
    def _gen_clustered_vectors(rng, count, dim, num_clusters=16):
        """Generate structured clustered float32 vectors suitable for trainable IVF indexes."""
        centers = rng.normal(loc=0.0, scale=1.0, size=(num_clusters, dim)).astype(np.float32)
        cluster_ids = rng.integers(0, num_clusters, size=count)
        noise = rng.normal(loc=0.0, scale=0.1, size=(count, dim)).astype(np.float32)
        vectors = centers[cluster_ids] + noise
        return vectors.tolist()

    @staticmethod
    def _restart_milvus_via_env():
        """Run user-supplied restart command for L3 post-restart regression tests."""
        restart_cmd = os.getenv("MILVUS_RESTART_CMD", "").strip()
        if not restart_cmd:
            pytest.skip("MILVUS_RESTART_CMD is required to restart Milvus/DataCoord for this L3 case")
        log.info(f"Running MILVUS_RESTART_CMD: {restart_cmd}")
        res = subprocess.run(restart_cmd, shell=True, check=False, capture_output=True, text=True, timeout=300)
        assert res.returncode == 0, (
            f"MILVUS_RESTART_CMD failed (rc={res.returncode}): stdout={res.stdout[-500:]} stderr={res.stderr[-500:]}"
        )

    def _wait_for_client_reconnect(self, timeout=60):
        """Reconnect MilvusClient with bounded retry after a server/DataCoord restart."""
        deadline = time.time() + timeout
        last_err = None
        while time.time() < deadline:
            uri = cf.param_info.param_uri or f"http://{cf.param_info.param_host}:{cf.param_info.param_port}"
            res, is_succ = self.init_milvus_client(
                uri=uri,
                token=cf.param_info.param_token,
                check_task=CheckTasks.check_nothing,
            )
            if is_succ and res is not None:
                return res
            last_err = res
            time.sleep(2)
        raise AssertionError(f"Failed to reconnect MilvusClient within {timeout}s after restart: {last_err}")

    def _run_snapshot_restore_segment_size_check(
        self, collection_name, restart_before_snapshot=False, minio_host=None, minio_bucket=None
    ):
        """Shared flow verifying DataCoord flushed segment mem_size, NullCounts stats, and nullable vector indexing."""
        if restart_before_snapshot and not os.getenv("MILVUS_RESTART_CMD", "").strip():
            pytest.skip("MILVUS_RESTART_CMD is required to restart Milvus/DataCoord for this L3 case")

        client = self._client()
        snapshot_name = cf.gen_unique_str(prefix)
        verify_snapshot_name = cf.gen_unique_str(prefix + "_verify")
        restored_collection_name = cf.gen_unique_str(prefix + "_restored")

        nb = 3000
        expected_null_count = nb // 10  # 300 nulls -> 2700 non-null vectors (>= 1024 trainable threshold)
        schema, _ = self.create_schema(client, enable_dynamic_field=False, auto_id=False)
        schema.add_field("id", DataType.INT64, is_primary=True)
        schema.add_field("vector", DataType.FLOAT_VECTOR, dim=default_dim)
        schema.add_field("nullable_vector", DataType.FLOAT_VECTOR, dim=default_dim, nullable=True)
        schema.add_field("varchar_field", DataType.VARCHAR, max_length=256)

        # Create the collection without auto-loading so nullable_vector stays unindexed before snapshot.
        self.create_collection(
            client,
            collection_name,
            schema=schema,
            num_shards=1,
        )
        index_params, _ = self.prepare_index_params(client)
        index_params.add_index("vector", index_type="IVF_FLAT", metric_type="L2", params={"nlist": 32})
        self.create_index(client, collection_name, index_params)

        snapshot_created = False
        verify_snapshot_created = False
        restored_created = False
        try:
            rng = np.random.default_rng(seed=56343)
            vectors = self._gen_clustered_vectors(rng, nb, default_dim)
            nullable_vectors = self._gen_clustered_vectors(rng, nb, default_dim)
            rows = [
                {
                    "id": i,
                    "vector": vectors[i],
                    "nullable_vector": None if i % 10 == 0 else nullable_vectors[i],
                    "varchar_field": f"payload_{i:06d}_{'x' * 64}",
                }
                for i in range(nb)
            ]
            self.insert(client, collection_name, rows)
            self.flush(client, collection_name)

            source_desc, _ = self.describe_collection(client, collection_name)
            source_collection_id = source_desc["collection_id"]
            source_segments = self._wait_for_datacoord_flushed_segments(source_collection_id, expected_rows=nb)
            source_total_mem_size = sum(int(seg.get("mem_size", 0)) for seg in source_segments)

            # Raw float32 payload of 3000 dense + 2700 nullable 128D vectors is ~2.78 MB.
            # Require at least half of that so statslog-only fallback (tens of KB) cannot pass.
            expected_min_bytes = (nb * default_dim * 4 * 2) // 2
            assert source_total_mem_size >= expected_min_bytes, (
                f"Source DataCoord flushed mem_size unexpectedly small: "
                f"{source_total_mem_size} < {expected_min_bytes}, segments={source_segments}"
            )

            if restart_before_snapshot:
                # Restart DataCoord/standalone so Storage V3 segments reload from etcd as manifest-only
                # (empty Binlogs, persisted Statistics), matching the #56343 reproduction precondition.
                self._restart_milvus_via_env()
                client = self._wait_for_client_reconnect(timeout=60)
                source_segments = self._wait_for_datacoord_flushed_segments(source_collection_id, expected_rows=nb)
                source_total_mem_size = sum(int(seg.get("mem_size", 0)) for seg in source_segments)
                assert source_total_mem_size >= expected_min_bytes, (
                    f"Post-restart source DataCoord flushed mem_size unexpectedly small: "
                    f"{source_total_mem_size} < {expected_min_bytes}, segments={source_segments}"
                )

            self.create_snapshot(client, snapshot_name, collection_name)
            snapshot_created = True

            # Verify the source snapshot's persisted datapb.Statistics (and for the restart case, confirm
            # the #56343 manifest-only precondition: storage_version == 3, packed manifest, empty binlog_files).
            source_nullable_field_id = next(
                int(f["field_id"]) for f in source_desc["fields"] if f["name"] == "nullable_vector"
            )
            source_snap_info, _ = self.describe_snapshot(client, snapshot_name, collection_name)
            minio_cfg = etc.get_minio_config(minio_host, minio_bucket)
            store = etc.new_minio_client(minio_cfg)
            source_stats = self._read_snapshot_segment_statistics(
                store, minio_cfg["bucket"], source_snap_info.s3_location
            )
            assert sum(item["insert_binlog_size"] for item in source_stats) >= expected_min_bytes, (
                f"Source snapshot Statistics.insert_binlog_size below floor: {source_stats}"
            )
            assert all(source_nullable_field_id in item["null_counts"] for item in source_stats), (
                f"Source snapshot missing NullCounts for nullable_vector field_id={source_nullable_field_id}: "
                f"{source_stats}"
            )
            source_null_count = sum(item["null_counts"][source_nullable_field_id] for item in source_stats)
            assert source_null_count == expected_null_count, (
                f"Source snapshot NullCounts mismatch for nullable_vector field_id={source_nullable_field_id}: "
                f"expected {expected_null_count}, got {source_null_count}, stats={source_stats}"
            )
            if restart_before_snapshot:
                assert all(item["storage_version"] == 3 for item in source_stats), (
                    f"Expected Storage V3 segments after restart for #56343 precondition: {source_stats}"
                )
                assert all(item["has_packed_manifest"] for item in source_stats), (
                    f"Expected packed manifest reference after restart for #56343 precondition: {source_stats}"
                )
                assert all(not item["binlog_files"] for item in source_stats), (
                    f"Expected empty binlog_files (manifest-only segment) after restart for #56343: {source_stats}"
                )

            job_id, _ = self.restore_snapshot(client, snapshot_name, collection_name, restored_collection_name)
            restored_created = True
            wait_for_restore_complete(self, client, job_id)

            restored_desc, _ = self.describe_collection(client, restored_collection_name)
            restored_collection_id = restored_desc["collection_id"]
            nullable_field_id = next(
                int(f["field_id"]) for f in restored_desc["fields"] if f["name"] == "nullable_vector"
            )
            restored_segments = self._wait_for_datacoord_flushed_segments(restored_collection_id, expected_rows=nb)
            restored_total_mem_size = sum(int(seg.get("mem_size", 0)) for seg in restored_segments)
            log.info(
                f"Snapshot restore DataCoord segment mem_size comparison "
                f"(restart_before_snapshot={restart_before_snapshot}): "
                f"source={source_total_mem_size} ({len(source_segments)} segs), "
                f"restored={restored_total_mem_size} ({len(restored_segments)} segs)"
            )

            assert restored_total_mem_size >= expected_min_bytes, (
                f"Restored DataCoord flushed mem_size dropped below insert payload floor "
                f"(possible #56343 insert-stats loss): restored={restored_total_mem_size}, "
                f"source={source_total_mem_size}, segments={restored_segments}"
            )
            allowed_delta = max(int(source_total_mem_size * 0.1), 64 * 1024)
            assert abs(restored_total_mem_size - source_total_mem_size) <= allowed_delta, (
                f"Restored DataCoord flushed mem_size diverged from source: "
                f"restored={restored_total_mem_size}, source={source_total_mem_size}, "
                f"allowed_delta={allowed_delta}, restored_segments={restored_segments}"
            )

            # Directly verify restored DataCoord segment Statistics (including NullCounts for nullable_vector)
            # by snapshotting the restored collection and decoding the persisted datapb.Statistics payload.
            self.create_snapshot(client, verify_snapshot_name, restored_collection_name)
            verify_snapshot_created = True
            verify_snap_info, _ = self.describe_snapshot(client, verify_snapshot_name, restored_collection_name)
            restored_stats = self._read_snapshot_segment_statistics(
                store, minio_cfg["bucket"], verify_snap_info.s3_location
            )
            assert sum(item["insert_binlog_size"] for item in restored_stats) >= expected_min_bytes, (
                f"Restored snapshot Statistics.insert_binlog_size below floor: {restored_stats}"
            )
            assert all(nullable_field_id in item["null_counts"] for item in restored_stats), (
                f"Missing NullCounts entry for nullable_vector field_id={nullable_field_id}: {restored_stats}"
            )
            restored_null_count = sum(item["null_counts"][nullable_field_id] for item in restored_stats)
            assert restored_null_count == expected_null_count, (
                f"Restored NullCounts mismatch for nullable_vector field_id={nullable_field_id}: "
                f"expected {expected_null_count}, got {restored_null_count}, stats={restored_stats}"
            )
            self.drop_snapshot(client, verify_snapshot_name, restored_collection_name)
            verify_snapshot_created = False

            # Build a trainable index on the restored nullable vector and verify DataCoord dispatched
            # a real worker build specifically for nullable_vector's index_id.
            nullable_index_params, _ = self.prepare_index_params(client)
            nullable_index_params.add_index(
                "nullable_vector",
                index_type="IVF_FLAT",
                metric_type="L2",
                params={"nlist": 32},
            )
            self.create_index(client, restored_collection_name, nullable_index_params, sync=True)

            idx_desc, _ = self.describe_index(client, restored_collection_name, "nullable_vector")
            assert idx_desc.get("state") == "Finished", f"Expected Finished index state, got {idx_desc}"
            assert idx_desc.get("indexed_rows") == nb, f"Expected indexed_rows={nb}, got {idx_desc}"

            nullable_index_id = self._get_datacoord_index_id(restored_collection_id, "nullable_vector")

            def refresh_stats():
                name = cf.gen_unique_str(prefix + "_indexed")
                self.create_snapshot(client, name, restored_collection_name)
                try:
                    info, _ = self.describe_snapshot(client, name, restored_collection_name)
                    stats = self._read_snapshot_segment_statistics(store, minio_cfg["bucket"], info.s3_location)
                    assert sum(item["null_counts"][nullable_field_id] for item in stats) == expected_null_count
                    return stats
                finally:
                    self.drop_snapshot(client, name, restored_collection_name)

            self._assert_nullable_index_builds(
                restored_collection_id,
                nullable_index_id,
                nullable_field_id,
                restored_stats,
                self._index_build_threshold(client),
                refresh_stats,
            )

            self.load_collection(client, restored_collection_name)
            res, _ = self.query(client, restored_collection_name, filter="", output_fields=["count(*)"])
            assert res[0]["count(*)"] == nb, f"Expected {nb} rows after restore, got {res[0]['count(*)']}"
        finally:
            if verify_snapshot_created:
                self.drop_snapshot(
                    client, verify_snapshot_name, restored_collection_name, check_task=CheckTasks.check_nothing
                )
            if snapshot_created:
                self.drop_snapshot(client, snapshot_name, collection_name, check_task=CheckTasks.check_nothing)
            if restored_created:
                self.drop_collection(client, restored_collection_name, check_task=CheckTasks.check_nothing)

    @pytest.mark.tags(CaseLabel.L3)
    def test_snapshot_restore_preserves_datacoord_segment_size(self, minio_host, minio_bucket):
        """
        target: verify snapshot restore preserves DataCoord segment size statistics, NullCounts, and nullable vector indexability
        method: flush segment with >1024 rows and nullable vector (with nulls) -> record source mem_size via Proxy
                management GET /api/v1/_dc/segments?in=dc -> snapshot & restore -> compare restored
                flushed mem_size, verify persisted Statistics.NullCounts directly, and build trainable IVF_FLAT index
                on the restored nullable vector isolated by index_id
        expected: restored DataCoord flushed mem_size and NullCounts match source and restored nullable
                  vector is dispatched to a real index worker rather than fake-finishing
        """
        self._run_snapshot_restore_segment_size_check(
            cf.gen_collection_name_by_testcase_name(),
            restart_before_snapshot=False,
            minio_host=minio_host,
            minio_bucket=minio_bucket,
        )

    @pytest.mark.tags(CaseLabel.L3)
    def test_snapshot_restore_after_restart_preserves_datacoord_segment_size(self, minio_host, minio_bucket):
        """
        target: regression test for #56343 — verify manifest-only Storage V3 segments preserve DataCoord
                segment size statistics, NullCounts, and nullable vector indexability after DataCoord restart + restore
        method: flush Storage V3 segment -> restart Milvus/DataCoord via MILVUS_RESTART_CMD so segment
                reloads from etcd with empty Binlogs -> snapshot & restore -> compare DataCoord flushed
                mem_size via GET /api/v1/_dc/segments?in=dc, verify Statistics.NullCounts directly, and build
                IVF_FLAT on nullable_vector isolated by index_id
        expected: restored DataCoord flushed mem_size and NullCounts match post-restart source (do not drop
                  to 0/missing) and restored nullable vector builds on a worker rather than fake-finishing
        """
        self._run_snapshot_restore_segment_size_check(
            cf.gen_collection_name_by_testcase_name(),
            restart_before_snapshot=True,
            minio_host=minio_host,
            minio_bucket=minio_bucket,
        )

    @pytest.mark.tags(CaseLabel.L1)
    def test_snapshot_restore_text_lob_after_source_drop(self, minio_host, minio_bucket):
        """
        target: verify snapshot restore copies out-of-line DataType.TEXT LOB objects independently of source
        method: insert inline and >64 KiB LOB payloads into a DataType.TEXT field with enable_match and BM25 ->
                flush -> snapshot -> restore -> drop source snapshot and collection -> verify restored manifest
                references target-owned LOB objects in storage -> read back and query
        expected: restored manifests reference only target-owned existing LOB objects, every inline and >64 KiB LOB
                  payload matches byte-for-byte after source drop, and text_match plus BM25 search match oracle
        """
        version = os.getenv("MILVUS_STORAGE_VERSION")
        assert version in (None, "2", "3"), f"Invalid MILVUS_STORAGE_VERSION: {version!r}"
        if version == "2":
            pytest.skip("DataType.TEXT requires Storage V3")
        client = self._client()
        collection_name = cf.gen_collection_name_by_testcase_name()
        snapshot_name = cf.gen_unique_str(prefix)
        verify_snapshot_name = cf.gen_unique_str(prefix + "_verify_lob")
        restored_collection_name = cf.gen_unique_str(prefix + "_restored")

        schema, _ = self.create_schema(client, enable_dynamic_field=False, auto_id=False)
        schema.add_field("id", DataType.INT64, is_primary=True)
        schema.add_field("vector", DataType.FLOAT_VECTOR, dim=default_dim)
        schema.add_field("content", DataType.TEXT, enable_analyzer=True, enable_match=True)
        schema.add_field("content_bm25", DataType.SPARSE_FLOAT_VECTOR)
        schema.add_function(
            Function(
                name="content_lob_bm25",
                input_field_names=["content"],
                output_field_names=["content_bm25"],
                function_type=FunctionType.BM25,
            )
        )

        index_params, _ = self.prepare_index_params(client)
        index_params.add_index("vector", index_type="FLAT", metric_type="L2")
        index_params.add_index("content_bm25", index_type="SPARSE_INVERTED_INDEX", metric_type="BM25")
        # Jobs without an explicit storage version can detect V2 from the server's TEXT validation.
        response, created = self.create_collection(
            client,
            collection_name,
            schema=schema,
            index_params=index_params,
            num_shards=1,
            check_task=CheckTasks.check_nothing,
        )
        if (
            not created
            and version is None
            and response.code == 1100
            and "TEXT field requires StorageV3" in response.message
        ):
            pytest.skip("Server rejected DataType.TEXT because Storage V3 is disabled")
        assert created, response

        snapshot_created = False
        verify_snapshot_created = False
        restored_created = False
        try:
            rng = np.random.default_rng(seed=56346)
            # Mix short inline strings (<64 KiB) with out-of-line LOB payloads (>64 KiB).
            expected_texts = {}
            rows = []
            for i in range(12):
                if i % 2 == 0:
                    filler = f"lobchunk{i:02d} " * 7000  # ~77 KiB -> forces out-of-line LOB storage
                    sentinel = "lobsentinelzero" if i % 3 == 0 else f"lobsentinel{i % 3}"
                    text = f"lobheader{i} {sentinel} {filler} lobtail{i}"
                else:
                    text = f"inlinedoc{i} shorttoken{i % 3}"
                expected_texts[i] = text
                rows.append(
                    {
                        "id": i,
                        "vector": rng.normal(size=default_dim).astype(np.float32).tolist(),
                        "content": text,
                    }
                )

            self.insert(client, collection_name, rows)
            self.flush(client, collection_name)

            source_desc, _ = self.describe_collection(client, collection_name)
            source_collection_id = str(source_desc["collection_id"])

            self.create_snapshot(client, snapshot_name, collection_name)
            snapshot_created = True

            job_id, _ = self.restore_snapshot(client, snapshot_name, collection_name, restored_collection_name)
            restored_created = True
            wait_for_restore_complete(self, client, job_id, timeout=120)

            restored_desc, _ = self.describe_collection(client, restored_collection_name)
            restored_collection_id = str(restored_desc["collection_id"])
            content_field_id = next(int(f["field_id"]) for f in restored_desc["fields"] if f["name"] == "content")

            # Drop source snapshot and collection, then capture a verification snapshot before load
            # to verify the exact DataCoord-published Storage V3 manifest revisions point only at
            # target-owned LOB objects (not source paths masked by the 1h LOB GC safety window).
            self.drop_snapshot(client, snapshot_name, collection_name)
            snapshot_created = False
            self.drop_collection(client, collection_name)

            self.create_snapshot(client, verify_snapshot_name, restored_collection_name)
            verify_snapshot_created = True
            verify_snap_info, _ = self.describe_snapshot(client, verify_snapshot_name, restored_collection_name)

            minio_cfg = etc.get_minio_config(minio_host, minio_bucket)
            store = etc.new_minio_client(minio_cfg)
            verified_lobs = self._verify_restored_lob_manifests(
                store,
                minio_cfg["bucket"],
                verify_snap_info.s3_location,
                source_collection_id,
                restored_collection_id,
                content_field_id,
                expected_total_rows=len(expected_texts),
            )
            log.info(f"Verified target-owned restored LOB objects: {verified_lobs}")
            self.drop_snapshot(client, verify_snapshot_name, restored_collection_name)
            verify_snapshot_created = False

            self.load_collection(client, restored_collection_name)
            res, _ = self.query(
                client,
                restored_collection_name,
                filter="id >= 0",
                output_fields=["id", "content"],
                limit=50,
            )
            assert len(res) == len(expected_texts)
            assert {row["id"] for row in res} == set(expected_texts), (
                f"Restored LOB readback PK set mismatch: expected {sorted(expected_texts)}, "
                f"got {sorted(row['id'] for row in res)}"
            )
            for row in res:
                pk = row["id"]
                assert row["content"] == expected_texts[pk], (
                    f"TEXT/LOB payload mismatch at id={pk}: len={len(row['content'])} vs {len(expected_texts[pk])}"
                )

            expected_match_ids = {i for i in range(12) if i % 2 == 0 and i % 3 == 0}
            match_res, _ = self.query(
                client,
                restored_collection_name,
                filter='TEXT_MATCH(content, "lobsentinelzero")',
                output_fields=["id"],
                limit=20,
            )
            assert {r["id"] for r in match_res} == expected_match_ids

            bm25_res, _ = self.search(
                client,
                restored_collection_name,
                data=["lobsentinelzero"],
                anns_field="content_bm25",
                limit=len(expected_match_ids),
                output_fields=["id"],
            )
            assert {hit["id"] for hit in bm25_res[0]} == expected_match_ids
        finally:
            if verify_snapshot_created:
                self.drop_snapshot(
                    client, verify_snapshot_name, restored_collection_name, check_task=CheckTasks.check_nothing
                )
            if snapshot_created:
                self.drop_snapshot(client, snapshot_name, collection_name, check_task=CheckTasks.check_nothing)
            if restored_created:
                self.drop_collection(client, restored_collection_name, check_task=CheckTasks.check_nothing)


class TestMilvusClientSnapshotBoundary(TestMilvusClientSnapshotBase):
    """Test snapshot boundary conditions and edge cases"""

    @pytest.mark.tags(CaseLabel.L2)
    def test_snapshot_name_special_characters(self):
        """
        target: test snapshot name with special characters
        method: create snapshots with names containing special chars
        expected: should handle or reject appropriately
        """
        client = self._client()
        collection_name = cf.gen_collection_name_by_testcase_name()
        self.create_collection(client, collection_name, default_dim)

        valid_name = "snapshot_with_underscore"
        self.create_snapshot(client, valid_name, collection_name)
        snapshots, _ = self.list_snapshots(client, collection_name=collection_name)
        assert valid_name in snapshots
        self.drop_snapshot(client, valid_name, collection_name)

        invalid_names = [
            ("snapshot-with-dash", "snapshot name can only contain"),
            ("snapshot.with.dot", "snapshot name can only contain"),
            ("snapshot@with@at", "snapshot name can only contain"),
            ("snapshot#with#hash", "snapshot name can only contain"),
            ("snapshot with space", "snapshot name can only contain"),
            ("快照中文名称", "the first character of snapshot name must be an underscore or letter"),
            ("snapshot/with/slash", "snapshot name can only contain"),
        ]
        for name, err_msg in invalid_names:
            error = {ct.err_code: 1100, ct.err_msg: err_msg}
            self.create_snapshot(client, name, collection_name, check_task=CheckTasks.err_res, check_items=error)

    @pytest.mark.tags(CaseLabel.L2)
    def test_snapshot_name_max_length(self):
        """
        target: test snapshot name max length boundary
        method: create snapshot with 255-char name, then try 256-char name
        expected: 255-char name succeeds; 256-char name is rejected by name validation
        """
        client = self._client()
        collection_name = cf.gen_collection_name_by_testcase_name()
        self.create_collection(client, collection_name, default_dim)

        max_valid_name = "s" * 255
        too_long_name = "s" * 256

        self.create_snapshot(client, max_valid_name, collection_name)
        snapshots, _ = self.list_snapshots(client, collection_name=collection_name)
        assert max_valid_name in snapshots
        self.drop_snapshot(client, max_valid_name, collection_name)

        error = {ct.err_code: 1100, ct.err_msg: "the length of snapshot name must be not greater than limit"}
        self.create_snapshot(
            client,
            too_long_name,
            collection_name,
            check_task=CheckTasks.err_res,
            check_items=error,
        )

    @pytest.mark.tags(CaseLabel.L2)
    def test_snapshot_restore_progress_tracking(self):
        """
        target: verify restore progress is correctly reported
        method: monitor progress during restore
        expected: progress should go from 0 to 100, start_time should be set

        Fixed in PR #47096: Server now correctly sets start_time from RestoreSnapshotJob.StartedAt.
        """
        client = self._client()
        collection_name = cf.gen_collection_name_by_testcase_name()
        snapshot_name = cf.gen_unique_str(prefix)
        restored_collection_name = cf.gen_unique_str(prefix + "_restored")

        # Create collection with more data to slow down restore
        self.create_collection(client, collection_name, default_dim)
        rng = np.random.default_rng(seed=19530)
        rows = [
            {
                default_primary_key_field_name: i,
                default_vector_field_name: list(rng.random(default_dim)),
            }
            for i in range(5000)
        ]
        self.insert(client, collection_name, rows)
        self.flush(client, collection_name)

        self.create_snapshot(client, snapshot_name, collection_name)
        job_id, _ = self.restore_snapshot(client, snapshot_name, collection_name, restored_collection_name)

        # Track progress
        progress_values = []
        start_time = time.time()
        while time.time() - start_time < 120:
            state, _ = self.get_restore_snapshot_state(client, job_id)
            progress_values.append(state.progress)

            if state.state == "RestoreSnapshotCompleted":
                break
            if state.state == "RestoreSnapshotFailed":
                raise Exception(f"Restore failed: {state['reason']}")
            time.sleep(0.5)

        log.info(f"Progress values recorded: {progress_values}")

        # Verify progress was tracked
        assert 100 in progress_values, "Progress should reach 100 when completed"
        # Verify progress was monotonically increasing (or at least non-decreasing)
        for i in range(1, len(progress_values)):
            assert progress_values[i] >= progress_values[i - 1], (
                f"Progress should not decrease: {progress_values[i - 1]} -> {progress_values[i]}"
            )

        # Verify start_time and time_cost are set
        final_state, _ = self.get_restore_snapshot_state(client, job_id)
        assert final_state.start_time > 0, "start_time should be set"
        assert final_state.time_cost > 0, "time_cost should be > 0 after completion"

        # Cleanup
        self.drop_snapshot(client, snapshot_name, collection_name)
        self.drop_collection(client, restored_collection_name)

    @pytest.mark.tags(CaseLabel.L2)
    def test_snapshot_multiple_on_same_collection(self):
        """
        target: test creating multiple snapshots on same collection
        method: create several snapshots at different times
        expected: each snapshot captures its point-in-time state
        """
        client = self._client()
        collection_name = cf.gen_collection_name_by_testcase_name()

        self.create_collection(client, collection_name, default_dim)
        rng = np.random.default_rng(seed=19530)

        snapshots = []
        expected_counts = []

        # Create 3 snapshots at different data states
        for batch in range(3):
            # Insert 100 rows
            rows = [
                {
                    default_primary_key_field_name: i + batch * 100,
                    default_vector_field_name: list(rng.random(default_dim)),
                }
                for i in range(100)
            ]
            self.insert(client, collection_name, rows)
            self.flush(client, collection_name)

            # Create snapshot
            snapshot_name = f"{cf.gen_unique_str(prefix)}_batch{batch}"
            self.create_snapshot(client, snapshot_name, collection_name)
            snapshots.append(snapshot_name)
            expected_counts.append((batch + 1) * 100)

        # Restore each snapshot and verify correct count
        for i, snapshot_name in enumerate(snapshots):
            restored_name = cf.gen_unique_str(prefix + "_restored")
            job_id, _ = self.restore_snapshot(client, snapshot_name, collection_name, restored_name)
            wait_for_restore_complete(self, client, job_id)

            self.load_collection(client, restored_name)
            res, _ = self.query(client, restored_name, filter="id >= 0", output_fields=["count(*)"])
            actual_count = res[0]["count(*)"]

            assert actual_count == expected_counts[i], (
                f"Snapshot {i} should have {expected_counts[i]} rows, got {actual_count}"
            )

            self.drop_collection(client, restored_name)

        # Cleanup
        for snapshot_name in snapshots:
            self.drop_snapshot(client, snapshot_name, collection_name)

    @pytest.mark.tags(CaseLabel.L2)
    def test_snapshot_concurrent_restore(self):
        """
        target: test restoring same snapshot to multiple collections concurrently
        method: start multiple restore jobs from same snapshot
        expected: all restores should succeed independently
        """
        client = self._client()
        collection_name = cf.gen_collection_name_by_testcase_name()
        snapshot_name = cf.gen_unique_str(prefix)

        # Create collection with data
        self.create_collection(client, collection_name, default_dim)
        rng = np.random.default_rng(seed=19530)
        rows = [
            {
                default_primary_key_field_name: i,
                default_vector_field_name: list(rng.random(default_dim)),
            }
            for i in range(500)
        ]
        self.insert(client, collection_name, rows)
        self.flush(client, collection_name)

        # Create snapshot
        self.create_snapshot(client, snapshot_name, collection_name)

        # Start multiple concurrent restores
        num_restores = 3
        restore_jobs = []
        restored_names = []

        for i in range(num_restores):
            restored_name = cf.gen_unique_str(prefix + f"_restored_{i}")
            restored_names.append(restored_name)
            job_id, _ = self.restore_snapshot(client, snapshot_name, collection_name, restored_name)
            restore_jobs.append(job_id)

        # Wait for all to complete
        for job_id in restore_jobs:
            wait_for_restore_complete(self, client, job_id, timeout=120)

        # Verify all restored collections have correct data
        for restored_name in restored_names:
            self.load_collection(client, restored_name)
            res, _ = self.query(client, restored_name, filter="id >= 0", output_fields=["count(*)"])
            assert res[0]["count(*)"] == 500, f"{restored_name} should have 500 rows"
            self.drop_collection(client, restored_name)

        # Cleanup
        self.drop_snapshot(client, snapshot_name, collection_name)


class TestMilvusClientSnapshotNegative(TestMilvusClientSnapshotBase):
    """Test snapshot negative scenarios and error handling"""

    @pytest.mark.tags(CaseLabel.L2)
    def test_snapshot_restore_deleted_snapshot(self):
        """
        target: test restoring a snapshot that was deleted
        method: delete snapshot then try to restore
        expected: should fail with clear error message
        """
        client = self._client()
        collection_name = cf.gen_collection_name_by_testcase_name()
        snapshot_name = cf.gen_unique_str(prefix)
        restored_collection_name = cf.gen_unique_str(prefix + "_restored")

        # Create collection and snapshot
        self.create_collection(client, collection_name, default_dim)
        rng = np.random.default_rng(seed=19530)
        rows = [
            {
                default_primary_key_field_name: i,
                default_vector_field_name: list(rng.random(default_dim)),
            }
            for i in range(100)
        ]
        self.insert(client, collection_name, rows)
        self.flush(client, collection_name)
        self.create_snapshot(client, snapshot_name, collection_name)

        # Delete snapshot
        self.drop_snapshot(client, snapshot_name, collection_name)

        # Try to restore - should fail
        error = {ct.err_code: 1, ct.err_msg: "not found"}
        self.restore_snapshot(
            client,
            snapshot_name,
            collection_name,
            restored_collection_name,
            check_task=CheckTasks.err_res,
            check_items=error,
        )

    @pytest.mark.tags(CaseLabel.L2)
    def test_snapshot_cascade_delete_on_drop_collection(self):
        """
        target: test snapshots are cascade deleted when collection is dropped
        method: create snapshot, drop collection, recreate collection, list snapshots
        expected: snapshots should be automatically deleted with the collection

        Changed in PR #48143: snapshot lifecycle is now bound to collection.
        Dropping a collection cascades to delete all its snapshots.
        """
        client = self._client()
        collection_name = cf.gen_collection_name_by_testcase_name()
        snapshot_name = cf.gen_unique_str(prefix)

        # Create collection and snapshot
        self.create_collection(client, collection_name, default_dim)
        rng = np.random.default_rng(seed=19530)
        rows = [
            {
                default_primary_key_field_name: i,
                default_vector_field_name: list(rng.random(default_dim)),
            }
            for i in range(100)
        ]
        self.insert(client, collection_name, rows)
        self.flush(client, collection_name)
        self.create_snapshot(client, snapshot_name, collection_name)

        # Verify snapshot exists before drop
        snapshots, _ = self.list_snapshots(client, collection_name=collection_name)
        assert snapshot_name in snapshots, "Snapshot should exist before collection drop"

        # Drop collection - should cascade delete snapshots
        self.drop_collection(client, collection_name)

        # Recreate collection with same name (this is a new collection)
        self.create_collection(client, collection_name, default_dim)

        # Snapshots should not exist for the new collection
        snapshots, _ = self.list_snapshots(client, collection_name=collection_name)
        assert len(snapshots) == 0, "Snapshots should be cascade deleted when collection is dropped"

    @pytest.mark.tags(CaseLabel.L2)
    def test_snapshot_schema_consistency_autoID(self):
        """
        target: verify auto_id setting is preserved in snapshot
        method: create collection with auto_id=True, snapshot and restore
        expected: restored collection should have same auto_id setting
        """
        client = self._client()
        collection_name = cf.gen_collection_name_by_testcase_name()
        snapshot_name = cf.gen_unique_str(prefix)
        restored_collection_name = cf.gen_unique_str(prefix + "_restored")

        # Create collection with auto_id=True
        schema, _ = self.create_schema(client, enable_dynamic_field=False, auto_id=True)
        schema.add_field("id", DataType.INT64, is_primary=True)
        schema.add_field("vector", DataType.FLOAT_VECTOR, dim=default_dim)

        index_params, _ = self.prepare_index_params(client)
        index_params.add_index("vector", metric_type="COSINE")

        self.create_collection(client, collection_name, schema=schema, index_params=index_params)

        # Insert data (no id needed since auto_id=True)
        rng = np.random.default_rng(seed=19530)
        rows = [{"vector": list(rng.random(default_dim))} for _ in range(100)]
        self.insert(client, collection_name, rows)
        self.flush(client, collection_name)

        # Create snapshot and restore
        self.create_snapshot(client, snapshot_name, collection_name)
        job_id, _ = self.restore_snapshot(client, snapshot_name, collection_name, restored_collection_name)
        wait_for_restore_complete(self, client, job_id)

        # Verify schema of restored collection
        desc, _ = self.describe_collection(client, restored_collection_name)
        # Check auto_id is preserved
        pk_field = [f for f in desc["fields"] if f.get("is_primary")][0]
        assert pk_field.get("auto_id", False), "auto_id should be preserved"

        # Verify can insert without id
        new_rows = [{"vector": list(rng.random(default_dim))} for _ in range(10)]
        self.insert(client, restored_collection_name, new_rows)

        # Cleanup
        self.drop_snapshot(client, snapshot_name, collection_name)
        self.drop_collection(client, restored_collection_name)


class TestMilvusClientSnapshotAllDataTypes(TestMilvusClientSnapshotBase):
    """
    L2 Test - Snapshot with all data types matrix testing
    Tests snapshot functionality with comprehensive data type coverage
    """

    @pytest.mark.tags(CaseLabel.L2)
    def test_snapshot_with_all_scalar_types(self):
        """
        target: test snapshot with all scalar data types
        method: create collection with all scalar types, snapshot and restore
        expected: all scalar data should be preserved correctly
        """
        client = self._client()
        collection_name = cf.gen_collection_name_by_testcase_name()
        snapshot_name = cf.gen_unique_str(prefix)
        restored_collection_name = cf.gen_unique_str(prefix + "_restored")

        # Create schema with all scalar types
        schema, _ = self.create_schema(client, enable_dynamic_field=False, auto_id=False)
        schema.add_field("id", DataType.INT64, is_primary=True)
        schema.add_field("vector", DataType.FLOAT_VECTOR, dim=default_dim)
        schema.add_field("int8_field", DataType.INT8)
        schema.add_field("int16_field", DataType.INT16)
        schema.add_field("int32_field", DataType.INT32)
        schema.add_field("bool_field", DataType.BOOL)
        schema.add_field("float_field", DataType.FLOAT)
        schema.add_field("double_field", DataType.DOUBLE)
        schema.add_field("varchar_field", DataType.VARCHAR, max_length=256)

        index_params, _ = self.prepare_index_params(client)
        index_params.add_index("vector", metric_type="COSINE")

        self.create_collection(client, collection_name, schema=schema, index_params=index_params)

        # Insert data with all scalar types
        rng = np.random.default_rng(seed=19530)
        rows = [
            {
                "id": i,
                "vector": list(rng.random(default_dim)),
                "int8_field": np.int8(i % 127),
                "int16_field": np.int16(i * 10),
                "int32_field": np.int32(i * 100),
                "bool_field": i % 2 == 0,
                "float_field": float(i * 0.5),
                "double_field": float(i * 1.5),
                "varchar_field": f"string_{i}",
            }
            for i in range(100)
        ]
        self.insert(client, collection_name, rows)
        self.flush(client, collection_name)

        # Create snapshot and restore
        self.create_snapshot(client, snapshot_name, collection_name)
        job_id, _ = self.restore_snapshot(client, snapshot_name, collection_name, restored_collection_name)
        wait_for_restore_complete(self, client, job_id)

        # Verify all scalar data
        self.load_collection(client, restored_collection_name)
        res, _ = self.query(
            client,
            restored_collection_name,
            filter="id >= 0",
            output_fields=[
                "id",
                "int8_field",
                "int16_field",
                "int32_field",
                "bool_field",
                "float_field",
                "double_field",
                "varchar_field",
            ],
        )
        assert len(res) == 100

        # Verify specific values
        for row in res:
            i = row["id"]
            assert row["int8_field"] == i % 127, f"int8_field mismatch at id={i}"
            assert row["int16_field"] == i * 10, f"int16_field mismatch at id={i}"
            assert row["int32_field"] == i * 100, f"int32_field mismatch at id={i}"
            assert row["bool_field"] == (i % 2 == 0), f"bool_field mismatch at id={i}"
            assert abs(row["float_field"] - i * 0.5) < 1e-5, f"float_field mismatch at id={i}"
            assert abs(row["double_field"] - i * 1.5) < 1e-10, f"double_field mismatch at id={i}"
            assert row["varchar_field"] == f"string_{i}", f"varchar_field mismatch at id={i}"

        # Cleanup
        self.drop_snapshot(client, snapshot_name, collection_name)
        self.drop_collection(client, restored_collection_name)

    @pytest.mark.tags(CaseLabel.L2)
    def test_snapshot_with_array_types(self):
        """
        target: test snapshot with array data types
        method: create collection with array fields, snapshot and restore
        expected: array data should be preserved correctly
        """
        client = self._client()
        collection_name = cf.gen_collection_name_by_testcase_name()
        snapshot_name = cf.gen_unique_str(prefix)
        restored_collection_name = cf.gen_unique_str(prefix + "_restored")

        # Create schema with array types
        schema, _ = self.create_schema(client, enable_dynamic_field=False, auto_id=False)
        schema.add_field("id", DataType.INT64, is_primary=True)
        schema.add_field("vector", DataType.FLOAT_VECTOR, dim=default_dim)
        schema.add_field("int_array", DataType.ARRAY, element_type=DataType.INT64, max_capacity=50)
        schema.add_field("float_array", DataType.ARRAY, element_type=DataType.FLOAT, max_capacity=50)
        schema.add_field(
            "varchar_array", DataType.ARRAY, element_type=DataType.VARCHAR, max_length=100, max_capacity=50
        )
        schema.add_field("bool_array", DataType.ARRAY, element_type=DataType.BOOL, max_capacity=50)

        index_params, _ = self.prepare_index_params(client)
        index_params.add_index("vector", metric_type="COSINE")

        self.create_collection(client, collection_name, schema=schema, index_params=index_params)

        # Insert data with array types
        rng = np.random.default_rng(seed=19530)
        rows = [
            {
                "id": i,
                "vector": list(rng.random(default_dim)),
                "int_array": [i * j for j in range(10)],
                "float_array": [float(i * j * 0.1) for j in range(10)],
                "varchar_array": [f"str_{i}_{j}" for j in range(5)],
                "bool_array": [j % 2 == 0 for j in range(5)],
            }
            for i in range(100)
        ]
        self.insert(client, collection_name, rows)
        self.flush(client, collection_name)

        # Create snapshot and restore
        self.create_snapshot(client, snapshot_name, collection_name)
        job_id, _ = self.restore_snapshot(client, snapshot_name, collection_name, restored_collection_name)
        wait_for_restore_complete(self, client, job_id)

        # Verify array data
        self.load_collection(client, restored_collection_name)
        res, _ = self.query(
            client,
            restored_collection_name,
            filter="id == 5",
            output_fields=["id", "int_array", "float_array", "varchar_array", "bool_array"],
        )
        assert len(res) == 1
        row = res[0]
        assert row["int_array"] == [5 * j for j in range(10)]
        assert row["varchar_array"] == [f"str_5_{j}" for j in range(5)]
        assert row["bool_array"] == [j % 2 == 0 for j in range(5)]

        # Cleanup
        self.drop_snapshot(client, snapshot_name, collection_name)
        self.drop_collection(client, restored_collection_name)

    @pytest.mark.tags(CaseLabel.L2)
    def test_snapshot_with_all_vector_types(self):
        """
        target: test snapshot with multiple vector types
        method: create collection with FloatVector, BinaryVector, Float16Vector, SparseVector (max 4 vectors)
        expected: all vector types should be preserved correctly
        Note: Milvus limits maximum 4 vector fields per collection
        """
        client = self._client()
        collection_name = cf.gen_collection_name_by_testcase_name()
        snapshot_name = cf.gen_unique_str(prefix)
        restored_collection_name = cf.gen_unique_str(prefix + "_restored")

        # Create schema with multiple vector types (max 4 allowed)
        schema, _ = self.create_schema(client, enable_dynamic_field=False, auto_id=False)
        schema.add_field("id", DataType.INT64, is_primary=True)
        schema.add_field("float_vector", DataType.FLOAT_VECTOR, dim=default_dim)
        schema.add_field("binary_vector", DataType.BINARY_VECTOR, dim=128)
        schema.add_field("float16_vector", DataType.FLOAT16_VECTOR, dim=default_dim)
        schema.add_field("sparse_vector", DataType.SPARSE_FLOAT_VECTOR)

        index_params, _ = self.prepare_index_params(client)
        index_params.add_index("float_vector", metric_type="COSINE")
        index_params.add_index("binary_vector", metric_type="HAMMING")
        index_params.add_index("float16_vector", metric_type="L2")
        index_params.add_index("sparse_vector", metric_type="IP", index_type="SPARSE_INVERTED_INDEX")

        self.create_collection(client, collection_name, schema=schema, index_params=index_params)

        # Generate test data
        rng = np.random.default_rng(seed=19530)
        rows = []
        for i in range(100):
            float_vec = list(rng.random(default_dim))
            binary_vec = bytes(rng.integers(0, 256, size=16, dtype=np.uint8))
            float16_vec = np.array(rng.random(default_dim), dtype=np.float16).tobytes()
            # Sparse vector: {dim_index: value}
            sparse_vec = {j: float(rng.random()) for j in rng.choice(1000, size=10, replace=False)}

            rows.append(
                {
                    "id": i,
                    "float_vector": float_vec,
                    "binary_vector": binary_vec,
                    "float16_vector": float16_vec,
                    "sparse_vector": sparse_vec,
                }
            )
        self.insert(client, collection_name, rows)
        self.flush(client, collection_name)

        # Create snapshot and restore
        self.create_snapshot(client, snapshot_name, collection_name)
        job_id, _ = self.restore_snapshot(client, snapshot_name, collection_name, restored_collection_name)
        wait_for_restore_complete(self, client, job_id)

        # Verify data count
        self.load_collection(client, restored_collection_name)
        res, _ = self.query(client, restored_collection_name, filter="id >= 0", output_fields=["count(*)"])
        assert res[0]["count(*)"] == 100

        # Verify search on float_vector works
        search_vectors = [list(rng.random(default_dim))]
        search_res, _ = self.search(
            client, restored_collection_name, search_vectors, anns_field="float_vector", limit=10, output_fields=["id"]
        )
        assert len(search_res[0]) == 10

        # Cleanup
        self.drop_snapshot(client, snapshot_name, collection_name)
        self.drop_collection(client, restored_collection_name)

    @pytest.mark.tags(CaseLabel.L2)
    def test_snapshot_with_nullable_fields(self):
        """
        target: test snapshot with nullable fields
        method: create collection with nullable fields, insert data with nulls
        expected: null values should be preserved correctly after restore
        """
        client = self._client()
        collection_name = cf.gen_collection_name_by_testcase_name()
        snapshot_name = cf.gen_unique_str(prefix)
        restored_collection_name = cf.gen_unique_str(prefix + "_restored")

        # Create schema with nullable fields
        schema, _ = self.create_schema(client, enable_dynamic_field=False, auto_id=False)
        schema.add_field("id", DataType.INT64, is_primary=True)
        schema.add_field("vector", DataType.FLOAT_VECTOR, dim=default_dim)
        schema.add_field("nullable_int", DataType.INT32, nullable=True)
        schema.add_field("nullable_varchar", DataType.VARCHAR, max_length=256, nullable=True)
        schema.add_field("nullable_float", DataType.FLOAT, nullable=True)

        index_params, _ = self.prepare_index_params(client)
        index_params.add_index("vector", metric_type="COSINE")

        self.create_collection(client, collection_name, schema=schema, index_params=index_params)

        # Insert data with some null values
        rng = np.random.default_rng(seed=19530)
        rows = []
        for i in range(100):
            row = {
                "id": i,
                "vector": list(rng.random(default_dim)),
                "nullable_int": i * 10 if i % 3 != 0 else None,
                "nullable_varchar": f"str_{i}" if i % 4 != 0 else None,
                "nullable_float": float(i * 0.5) if i % 5 != 0 else None,
            }
            rows.append(row)
        self.insert(client, collection_name, rows)
        self.flush(client, collection_name)

        # Create snapshot and restore
        self.create_snapshot(client, snapshot_name, collection_name)
        job_id, _ = self.restore_snapshot(client, snapshot_name, collection_name, restored_collection_name)
        wait_for_restore_complete(self, client, job_id)

        # Verify nullable fields
        self.load_collection(client, restored_collection_name)

        # Check rows with null values
        res, _ = self.query(
            client,
            restored_collection_name,
            filter="id == 0",  # i=0 should have nullable_int=None
            output_fields=["nullable_int", "nullable_varchar", "nullable_float"],
        )
        assert len(res) == 1
        assert res[0]["nullable_int"] is None, "nullable_int should be None for id=0"
        assert res[0]["nullable_varchar"] is None, "nullable_varchar should be None for id=0"
        assert res[0]["nullable_float"] is None, "nullable_float should be None for id=0"

        # Check rows with non-null values
        res, _ = self.query(
            client,
            restored_collection_name,
            filter="id == 7",  # i=7: nullable_int=70, nullable_varchar='str_7', nullable_float=3.5
            output_fields=["nullable_int", "nullable_varchar", "nullable_float"],
        )
        assert len(res) == 1
        assert res[0]["nullable_int"] == 70
        assert res[0]["nullable_varchar"] == "str_7"
        assert abs(res[0]["nullable_float"] - 3.5) < 1e-5

        # Cleanup
        self.drop_snapshot(client, snapshot_name, collection_name)
        self.drop_collection(client, restored_collection_name)

    @pytest.mark.tags(CaseLabel.L2)
    def test_snapshot_with_comprehensive_schema(self):
        """
        target: test snapshot with comprehensive schema covering all data types
        method: use gen_all_datatype_collection_schema (all scalars, arrays, vectors,
                struct array, BM25 function, MinHash function, nullable fields, text match)
                then snapshot and restore, verify data integrity
        expected: all field data should be preserved correctly after restore
        """
        client = self._client()
        collection_name = cf.gen_collection_name_by_testcase_name()
        snapshot_name = cf.gen_unique_str(prefix)
        restored_collection_name = cf.gen_unique_str(prefix + "_restored")

        # Generate comprehensive schema with all data types
        schema = cf.gen_all_datatype_collection_schema(
            dim=default_dim, enable_struct_array_field=True, enable_dynamic_field=True, nullable=True
        )

        # Create indexes for vector fields
        index_params, _ = self.prepare_index_params(client)
        index_params.add_index("float_vector", metric_type="COSINE")
        index_params.add_index("text_sparse_emb", metric_type="BM25", index_type="SPARSE_INVERTED_INDEX")
        index_params.add_index("minhash_emb", metric_type="HAMMING")
        # Struct array inner vector field also needs index
        index_params.add_index("array_struct[float_vector]", metric_type="COSINE")

        self.create_collection(client, collection_name, schema=schema, index_params=index_params)

        # Generate row data using schema-based data generator
        nb = 200
        data = cf.gen_row_data_by_schema(nb=nb, schema=schema)
        self.insert(client, collection_name, data)
        self.flush(client, collection_name)

        # Verify source collection
        self.load_collection(client, collection_name)
        res, _ = self.query(client, collection_name, filter="", output_fields=["count(*)"])
        assert res[0]["count(*)"] == nb

        # Create snapshot and restore
        self.create_snapshot(client, snapshot_name, collection_name)
        job_id, _ = self.restore_snapshot(client, snapshot_name, collection_name, restored_collection_name)
        wait_for_restore_complete(self, client, job_id)

        # Verify restored data count
        self.load_collection(client, restored_collection_name)
        res, _ = self.query(client, restored_collection_name, filter="", output_fields=["count(*)"])
        assert res[0]["count(*)"] == nb, f"Expected {nb} rows, got {res[0]['count(*)']}"

        # Verify text match works (BM25 function preserved)
        res, _ = self.query(
            client, restored_collection_name, filter='TEXT_MATCH(text, "the")', output_fields=["id", "text"]
        )
        log.info(f"Text match results: {len(res)} rows")

        # Verify float vector search works
        rng = np.random.default_rng(seed=19530)
        search_vectors = [list(rng.random(default_dim))]
        search_res, _ = self.search(
            client, restored_collection_name, search_vectors, anns_field="float_vector", limit=10, output_fields=["id"]
        )
        assert len(search_res[0]) > 0, "Float vector search should return results"

        # Verify scalar fields are preserved (PK field name is "int64")
        res, _ = self.query(
            client,
            restored_collection_name,
            filter="int64 >= 0",
            output_fields=["int64", "varchar", "json_field", "array_int", "array_bool", "array_struct"],
            limit=10,
        )
        assert len(res) > 0
        # Check at least one row has non-null array fields
        has_array_data = False
        has_struct_data = False
        for row in res:
            arr = row.get("array_int")
            if arr is not None and len(arr) > 0:
                has_array_data = True
            struct_arr = row.get("array_struct")
            if struct_arr is not None and len(struct_arr) > 0:
                has_struct_data = True
                assert "name" in struct_arr[0], "Struct element should have 'name'"
                assert "age" in struct_arr[0], "Struct element should have 'age'"
        assert has_array_data, "Should have rows with array_int data"
        assert has_struct_data, "Should have rows with array_struct data"

        # Cleanup
        self.drop_snapshot(client, snapshot_name, collection_name)
        self.drop_collection(client, restored_collection_name)

    @pytest.mark.tags(CaseLabel.L1)
    def test_snapshot_restores_struct_array_semantics_and_indexes(self):
        """
        target: verify snapshot restores Struct Array schema, nullability, nested indexes, and both search modes
        method: snapshot nullable Struct rows with empty and variable-length values plus separate embedding-list and
            element-vector sub-fields, restore to a new collection, and compare exact semantic observations
        expected: restored projection, predicates, complete valid ANN candidate sets, and index metadata equal source
        """
        client = self._client()
        collection_name = cf.gen_unique_str(f"{prefix}_struct_source")
        restored_collection_name = cf.gen_unique_str(f"{prefix}_struct_restored")
        snapshot_name = cf.gen_unique_str(f"{prefix}_struct")
        dim = 8

        schema = client.create_schema(auto_id=False, enable_dynamic_field=False)
        schema.add_field("id", DataType.INT64, is_primary=True)
        schema.add_field("vector", DataType.FLOAT_VECTOR, dim=dim)
        struct_schema = client.create_struct_field_schema()
        struct_schema.add_field("embedding", DataType.FLOAT_VECTOR, dim=dim)
        struct_schema.add_field("element_embedding", DataType.FLOAT_VECTOR, dim=dim)
        struct_schema.add_field("tag", DataType.VARCHAR, max_length=32)
        schema.add_field(
            "events",
            datatype=DataType.ARRAY,
            element_type=DataType.STRUCT,
            struct_schema=struct_schema,
            max_capacity=4,
            nullable=True,
        )
        index_params = client.prepare_index_params()
        index_params.add_index("vector", index_type="HNSW", metric_type="COSINE", params={"M": 8, "efConstruction": 64})
        index_params.add_index(
            "events[embedding]",
            index_type="HNSW",
            metric_type="MAX_SIM_COSINE",
            params={"M": 8, "efConstruction": 64},
        )
        index_params.add_index(
            "events[element_embedding]",
            index_type="HNSW",
            metric_type="COSINE",
            params={"M": 8, "efConstruction": 64},
        )
        index_params.add_index("events[tag]", index_type="BITMAP")
        self.create_collection(
            client,
            collection_name,
            schema=schema,
            index_params=index_params,
            consistency_level="Strong",
        )

        def vector(axis):
            value = [0.0] * dim
            value[axis % dim] = 1.0
            return value

        def event(axis, tag):
            value = vector(axis)
            return {"embedding": value, "element_embedding": value, "tag": tag}

        rows = [
            {"id": 0, "vector": vector(0), "events": None},
            {"id": 1, "vector": vector(1), "events": []},
            {"id": 2, "vector": vector(2), "events": [event(0, "target"), event(2, "other")]},
            {"id": 3, "vector": vector(3), "events": [event(1, "control")]},
        ]
        self.insert(client, collection_name, rows)
        self.flush(client, collection_name)
        self.load_collection(client, collection_name)

        def collect_observations(target_collection):
            projected = self.query(
                client,
                target_collection,
                filter="id >= 0",
                output_fields=["id", "events"],
                limit=len(rows),
            )[0]
            contains = self.query(
                client,
                target_collection,
                filter='array_contains(events[tag], "target")',
                output_fields=["id"],
                limit=len(rows),
            )[0]
            matched = self.query(
                client,
                target_collection,
                filter='MATCH_ANY(events, $[tag] == "target")',
                output_fields=["id"],
                limit=len(rows),
            )[0]
            element_hits = self.search(
                client,
                target_collection,
                data=[vector(0)],
                anns_field="events[element_embedding]",
                search_params={"metric_type": "COSINE", "params": {"ef": 64}},
                output_fields=["id"],
                limit=3,
            )[0][0]
            tensor = EmbeddingList()
            tensor.add(vector(0))
            embedding_hits = self.search(
                client,
                target_collection,
                data=[tensor],
                anns_field="events[embedding]",
                search_params={"metric_type": "MAX_SIM_COSINE", "params": {"ef": 32}},
                output_fields=["id"],
                limit=2,
            )[0][0]
            return {
                "projection": sorted((row["id"], row["events"]) for row in projected),
                "contains_ids": sorted(row["id"] for row in contains),
                "match_ids": sorted(row["id"] for row in matched),
                "element_keys": sorted((hit["id"], hit["offset"]) for hit in element_hits),
                "embedding_ids": sorted(hit["id"] for hit in embedding_hits),
                "indexes": sorted(client.list_indexes(target_collection)),
            }

        source_observations = collect_observations(collection_name)
        assert source_observations["contains_ids"] == [2]
        assert source_observations["match_ids"] == [2]
        assert source_observations["element_keys"] == [(2, 0), (2, 1), (3, 0)]
        assert source_observations["embedding_ids"] == [2, 3]

        self.create_snapshot(client, snapshot_name, collection_name)
        job_id = self.restore_snapshot(
            client,
            snapshot_name,
            collection_name,
            restored_collection_name,
        )[0]
        wait_for_restore_complete(self, client, job_id)
        self.load_collection(client, restored_collection_name)
        try:
            restored_observations = collect_observations(restored_collection_name)
            for key in ("projection", "contains_ids", "match_ids", "element_keys", "indexes"):
                assert restored_observations[key] == source_observations[key]
            assert restored_observations["embedding_ids"] == [2, 3]
        finally:
            self.drop_snapshot(client, snapshot_name, collection_name)
            self.drop_collection(client, restored_collection_name)

    @pytest.mark.tags(CaseLabel.L2)
    def test_snapshot_with_bfloat16_vector(self):
        """
        target: test snapshot with BFloat16 vector type
        method: create collection with BFloat16Vector field, snapshot and restore
        expected: BFloat16 vector data should be preserved correctly
        """
        client = self._client()
        collection_name = cf.gen_collection_name_by_testcase_name()
        snapshot_name = cf.gen_unique_str(prefix)
        restored_collection_name = cf.gen_unique_str(prefix + "_restored")

        schema, _ = self.create_schema(client, enable_dynamic_field=False, auto_id=False)
        schema.add_field("id", DataType.INT64, is_primary=True)
        schema.add_field("float_vector", DataType.FLOAT_VECTOR, dim=default_dim)
        schema.add_field("bfloat16_vector", DataType.BFLOAT16_VECTOR, dim=default_dim)

        index_params, _ = self.prepare_index_params(client)
        index_params.add_index("float_vector", metric_type="COSINE")
        index_params.add_index("bfloat16_vector", metric_type="L2")

        self.create_collection(client, collection_name, schema=schema, index_params=index_params)

        rng = np.random.default_rng(seed=19530)
        rows = [
            {
                "id": i,
                "float_vector": list(rng.random(default_dim)),
                "bfloat16_vector": np.array(rng.random(default_dim), dtype=bfloat16),
            }
            for i in range(100)
        ]
        self.insert(client, collection_name, rows)
        self.flush(client, collection_name)

        # Create snapshot and restore
        self.create_snapshot(client, snapshot_name, collection_name)
        job_id, _ = self.restore_snapshot(client, snapshot_name, collection_name, restored_collection_name)
        wait_for_restore_complete(self, client, job_id)

        # Verify data count
        self.load_collection(client, restored_collection_name)
        res, _ = self.query(client, restored_collection_name, filter="id >= 0", output_fields=["count(*)"])
        assert res[0]["count(*)"] == 100

        # Verify search on bfloat16 vector works
        search_vectors = [np.array(rng.random(default_dim), dtype=bfloat16)]
        res, _ = self.search(
            client,
            restored_collection_name,
            search_vectors,
            anns_field="bfloat16_vector",
            limit=10,
            output_fields=["id"],
        )
        assert len(res[0]) == 10

        # Cleanup
        self.drop_snapshot(client, snapshot_name, collection_name)
        self.drop_collection(client, restored_collection_name)

    @pytest.mark.tags(CaseLabel.L2)
    def test_snapshot_with_all_array_element_types(self):
        """
        target: test snapshot with all array element types
        method: create collection with Array[Int8/Int16/Int32/Int64/Float/Double/Bool/VarChar]
        expected: all array data should be preserved correctly after restore
        """
        client = self._client()
        collection_name = cf.gen_collection_name_by_testcase_name()
        snapshot_name = cf.gen_unique_str(prefix)
        restored_collection_name = cf.gen_unique_str(prefix + "_restored")

        schema, _ = self.create_schema(client, enable_dynamic_field=False, auto_id=False)
        schema.add_field("id", DataType.INT64, is_primary=True)
        schema.add_field("vector", DataType.FLOAT_VECTOR, dim=default_dim)
        schema.add_field("arr_int8", DataType.ARRAY, element_type=DataType.INT8, max_capacity=20)
        schema.add_field("arr_int16", DataType.ARRAY, element_type=DataType.INT16, max_capacity=20)
        schema.add_field("arr_int32", DataType.ARRAY, element_type=DataType.INT32, max_capacity=20)
        schema.add_field("arr_int64", DataType.ARRAY, element_type=DataType.INT64, max_capacity=20)
        schema.add_field("arr_float", DataType.ARRAY, element_type=DataType.FLOAT, max_capacity=20)
        schema.add_field("arr_double", DataType.ARRAY, element_type=DataType.DOUBLE, max_capacity=20)
        schema.add_field("arr_bool", DataType.ARRAY, element_type=DataType.BOOL, max_capacity=20)
        schema.add_field("arr_varchar", DataType.ARRAY, element_type=DataType.VARCHAR, max_length=100, max_capacity=20)

        index_params, _ = self.prepare_index_params(client)
        index_params.add_index("vector", metric_type="COSINE")

        self.create_collection(client, collection_name, schema=schema, index_params=index_params)

        rng = np.random.default_rng(seed=19530)
        rows = [
            {
                "id": i,
                "vector": list(rng.random(default_dim)),
                "arr_int8": [int(np.int8(j)) for j in range(5)],
                "arr_int16": [int(np.int16(i * 10 + j)) for j in range(5)],
                "arr_int32": [i * 100 + j for j in range(5)],
                "arr_int64": [i * 1000 + j for j in range(5)],
                "arr_float": [float(i * 0.1 + j * 0.01) for j in range(5)],
                "arr_double": [float(i * 1.1 + j * 0.11) for j in range(5)],
                "arr_bool": [j % 2 == 0 for j in range(5)],
                "arr_varchar": [f"s_{i}_{j}" for j in range(5)],
            }
            for i in range(100)
        ]
        self.insert(client, collection_name, rows)
        self.flush(client, collection_name)

        # Create snapshot and restore
        self.create_snapshot(client, snapshot_name, collection_name)
        job_id, _ = self.restore_snapshot(client, snapshot_name, collection_name, restored_collection_name)
        wait_for_restore_complete(self, client, job_id)

        # Verify data
        self.load_collection(client, restored_collection_name)
        res, _ = self.query(
            client,
            restored_collection_name,
            filter="id == 5",
            output_fields=[
                "arr_int8",
                "arr_int16",
                "arr_int32",
                "arr_int64",
                "arr_float",
                "arr_double",
                "arr_bool",
                "arr_varchar",
            ],
        )
        assert len(res) == 1
        row = res[0]
        assert row["arr_int32"] == [500, 501, 502, 503, 504]
        assert row["arr_int64"] == [5000, 5001, 5002, 5003, 5004]
        assert row["arr_bool"] == [True, False, True, False, True]
        assert row["arr_varchar"] == ["s_5_0", "s_5_1", "s_5_2", "s_5_3", "s_5_4"]

        # Cleanup
        self.drop_snapshot(client, snapshot_name, collection_name)
        self.drop_collection(client, restored_collection_name)


class TestMilvusClientSnapshotAllIndexTypes(TestMilvusClientSnapshotBase):
    """
    L2 Test - Snapshot with all index types testing
    Tests snapshot functionality with various index configurations
    """

    @pytest.mark.tags(CaseLabel.L2)
    def test_snapshot_with_ivf_flat_index(self):
        """
        target: test snapshot preserves IVF_FLAT index
        method: create collection with IVF_FLAT index, snapshot and restore
        expected: index type and parameters should be preserved
        """
        client = self._client()
        collection_name = cf.gen_collection_name_by_testcase_name()
        snapshot_name = cf.gen_unique_str(prefix)
        restored_collection_name = cf.gen_unique_str(prefix + "_restored")

        schema, _ = self.create_schema(client, enable_dynamic_field=False, auto_id=False)
        schema.add_field("id", DataType.INT64, is_primary=True)
        schema.add_field("vector", DataType.FLOAT_VECTOR, dim=default_dim)

        index_params, _ = self.prepare_index_params(client)
        index_params.add_index("vector", metric_type="L2", index_type="IVF_FLAT", params={"nlist": 128})

        self.create_collection(client, collection_name, schema=schema, index_params=index_params)

        rng = np.random.default_rng(seed=19530)
        rows = [{"id": i, "vector": list(rng.random(default_dim))} for i in range(1000)]
        self.insert(client, collection_name, rows)
        self.flush(client, collection_name)

        # Create snapshot and restore
        self.create_snapshot(client, snapshot_name, collection_name)
        job_id, _ = self.restore_snapshot(client, snapshot_name, collection_name, restored_collection_name)
        wait_for_restore_complete(self, client, job_id)

        # Verify index and search
        self.load_collection(client, restored_collection_name)
        search_vectors = [list(rng.random(default_dim))]
        res, _ = self.search(
            client,
            restored_collection_name,
            search_vectors,
            search_params={"nprobe": 16},
            limit=10,
            output_fields=["id"],
        )
        assert len(res[0]) == 10

        # Cleanup
        self.drop_snapshot(client, snapshot_name, collection_name)
        self.drop_collection(client, restored_collection_name)

    @pytest.mark.tags(CaseLabel.L2)
    def test_snapshot_with_ivf_sq8_index(self):
        """
        target: test snapshot preserves IVF_SQ8 index
        method: create collection with IVF_SQ8 index, snapshot and restore
        expected: index type and parameters should be preserved
        """
        client = self._client()
        collection_name = cf.gen_collection_name_by_testcase_name()
        snapshot_name = cf.gen_unique_str(prefix)
        restored_collection_name = cf.gen_unique_str(prefix + "_restored")

        schema, _ = self.create_schema(client, enable_dynamic_field=False, auto_id=False)
        schema.add_field("id", DataType.INT64, is_primary=True)
        schema.add_field("vector", DataType.FLOAT_VECTOR, dim=default_dim)

        index_params, _ = self.prepare_index_params(client)
        index_params.add_index("vector", metric_type="L2", index_type="IVF_SQ8", params={"nlist": 128})

        self.create_collection(client, collection_name, schema=schema, index_params=index_params)

        rng = np.random.default_rng(seed=19530)
        rows = [{"id": i, "vector": list(rng.random(default_dim))} for i in range(1000)]
        self.insert(client, collection_name, rows)
        self.flush(client, collection_name)

        # Create snapshot and restore
        self.create_snapshot(client, snapshot_name, collection_name)
        job_id, _ = self.restore_snapshot(client, snapshot_name, collection_name, restored_collection_name)
        wait_for_restore_complete(self, client, job_id)

        # Verify search works
        self.load_collection(client, restored_collection_name)
        search_vectors = [list(rng.random(default_dim))]
        res, _ = self.search(
            client,
            restored_collection_name,
            search_vectors,
            search_params={"nprobe": 16},
            limit=10,
            output_fields=["id"],
        )
        assert len(res[0]) == 10

        # Cleanup
        self.drop_snapshot(client, snapshot_name, collection_name)
        self.drop_collection(client, restored_collection_name)

    @pytest.mark.tags(CaseLabel.L2)
    def test_snapshot_with_ivf_pq_index(self):
        """
        target: test snapshot preserves IVF_PQ index
        method: create collection with IVF_PQ index, snapshot and restore
        expected: index type and parameters should be preserved
        """
        client = self._client()
        collection_name = cf.gen_collection_name_by_testcase_name()
        snapshot_name = cf.gen_unique_str(prefix)
        restored_collection_name = cf.gen_unique_str(prefix + "_restored")

        schema, _ = self.create_schema(client, enable_dynamic_field=False, auto_id=False)
        schema.add_field("id", DataType.INT64, is_primary=True)
        schema.add_field("vector", DataType.FLOAT_VECTOR, dim=default_dim)

        index_params, _ = self.prepare_index_params(client)
        index_params.add_index(
            "vector", metric_type="L2", index_type="IVF_PQ", params={"nlist": 128, "m": 16, "nbits": 8}
        )

        self.create_collection(client, collection_name, schema=schema, index_params=index_params)

        rng = np.random.default_rng(seed=19530)
        rows = [{"id": i, "vector": list(rng.random(default_dim))} for i in range(1000)]
        self.insert(client, collection_name, rows)
        self.flush(client, collection_name)

        # Create snapshot and restore
        self.create_snapshot(client, snapshot_name, collection_name)
        job_id, _ = self.restore_snapshot(client, snapshot_name, collection_name, restored_collection_name)
        wait_for_restore_complete(self, client, job_id)

        # Verify search works
        self.load_collection(client, restored_collection_name)
        search_vectors = [list(rng.random(default_dim))]
        res, _ = self.search(
            client,
            restored_collection_name,
            search_vectors,
            search_params={"nprobe": 16},
            limit=10,
            output_fields=["id"],
        )
        assert len(res[0]) == 10

        # Cleanup
        self.drop_snapshot(client, snapshot_name, collection_name)
        self.drop_collection(client, restored_collection_name)

    @pytest.mark.tags(CaseLabel.L2)
    def test_snapshot_with_diskann_index(self):
        """
        target: test snapshot preserves DISKANN index
        method: create collection with DISKANN index, snapshot and restore
        expected: index type and parameters should be preserved
        """
        client = self._client()
        collection_name = cf.gen_collection_name_by_testcase_name()
        snapshot_name = cf.gen_unique_str(prefix)
        restored_collection_name = cf.gen_unique_str(prefix + "_restored")

        schema, _ = self.create_schema(client, enable_dynamic_field=False, auto_id=False)
        schema.add_field("id", DataType.INT64, is_primary=True)
        schema.add_field("vector", DataType.FLOAT_VECTOR, dim=default_dim)

        index_params, _ = self.prepare_index_params(client)
        index_params.add_index("vector", metric_type="L2", index_type="DISKANN")

        self.create_collection(client, collection_name, schema=schema, index_params=index_params)

        rng = np.random.default_rng(seed=19530)
        rows = [{"id": i, "vector": list(rng.random(default_dim))} for i in range(1000)]
        self.insert(client, collection_name, rows)
        self.flush(client, collection_name)

        # Create snapshot and restore
        self.create_snapshot(client, snapshot_name, collection_name)
        job_id, _ = self.restore_snapshot(client, snapshot_name, collection_name, restored_collection_name)
        wait_for_restore_complete(self, client, job_id)

        # Verify search works
        self.load_collection(client, restored_collection_name)
        search_vectors = [list(rng.random(default_dim))]
        res, _ = self.search(
            client,
            restored_collection_name,
            search_vectors,
            search_params={"search_list": 100},
            limit=10,
            output_fields=["id"],
        )
        assert len(res[0]) == 10

        # Cleanup
        self.drop_snapshot(client, snapshot_name, collection_name)
        self.drop_collection(client, restored_collection_name)

    @pytest.mark.tags(CaseLabel.L2)
    def test_snapshot_with_scann_index(self):
        """
        target: test snapshot preserves SCANN index
        method: create collection with SCANN index, snapshot and restore
        expected: index type and parameters should be preserved
        """
        client = self._client()
        collection_name = cf.gen_collection_name_by_testcase_name()
        snapshot_name = cf.gen_unique_str(prefix)
        restored_collection_name = cf.gen_unique_str(prefix + "_restored")

        schema, _ = self.create_schema(client, enable_dynamic_field=False, auto_id=False)
        schema.add_field("id", DataType.INT64, is_primary=True)
        schema.add_field("vector", DataType.FLOAT_VECTOR, dim=default_dim)

        index_params, _ = self.prepare_index_params(client)
        index_params.add_index("vector", metric_type="L2", index_type="SCANN", params={"nlist": 128})

        self.create_collection(client, collection_name, schema=schema, index_params=index_params)

        rng = np.random.default_rng(seed=19530)
        rows = [{"id": i, "vector": list(rng.random(default_dim))} for i in range(1000)]
        self.insert(client, collection_name, rows)
        self.flush(client, collection_name)

        # Create snapshot and restore
        self.create_snapshot(client, snapshot_name, collection_name)
        job_id, _ = self.restore_snapshot(client, snapshot_name, collection_name, restored_collection_name)
        wait_for_restore_complete(self, client, job_id)

        # Verify search works
        self.load_collection(client, restored_collection_name)
        search_vectors = [list(rng.random(default_dim))]
        res, _ = self.search(
            client,
            restored_collection_name,
            search_vectors,
            search_params={"nprobe": 16},
            limit=10,
            output_fields=["id"],
        )
        assert len(res[0]) == 10

        # Cleanup
        self.drop_snapshot(client, snapshot_name, collection_name)
        self.drop_collection(client, restored_collection_name)

    @pytest.mark.tags(CaseLabel.L2)
    def test_snapshot_with_scalar_index(self):
        """
        target: test snapshot preserves scalar field indexes
        method: create collection with scalar indexes, snapshot and restore
        expected: scalar indexes should be preserved and filter queries work
        """
        client = self._client()
        collection_name = cf.gen_collection_name_by_testcase_name()
        snapshot_name = cf.gen_unique_str(prefix)
        restored_collection_name = cf.gen_unique_str(prefix + "_restored")

        schema, _ = self.create_schema(client, enable_dynamic_field=False, auto_id=False)
        schema.add_field("id", DataType.INT64, is_primary=True)
        schema.add_field("vector", DataType.FLOAT_VECTOR, dim=default_dim)
        schema.add_field("category", DataType.INT32)
        schema.add_field("tag", DataType.VARCHAR, max_length=128)

        index_params, _ = self.prepare_index_params(client)
        index_params.add_index("vector", metric_type="COSINE")
        index_params.add_index("category", index_type="STL_SORT")
        index_params.add_index("tag", index_type="INVERTED")

        self.create_collection(client, collection_name, schema=schema, index_params=index_params)

        rng = np.random.default_rng(seed=19530)
        rows = [
            {
                "id": i,
                "vector": list(rng.random(default_dim)),
                "category": i % 10,
                "tag": f"tag_{i % 5}",
            }
            for i in range(500)
        ]
        self.insert(client, collection_name, rows)
        self.flush(client, collection_name)

        # Create snapshot and restore
        self.create_snapshot(client, snapshot_name, collection_name)
        job_id, _ = self.restore_snapshot(client, snapshot_name, collection_name, restored_collection_name)
        wait_for_restore_complete(self, client, job_id)

        # Verify scalar index works with filter
        self.load_collection(client, restored_collection_name)
        res, _ = self.query(client, restored_collection_name, filter="category == 5", output_fields=["count(*)"])
        assert res[0]["count(*)"] == 50  # 500/10 = 50 rows with category=5

        res, _ = self.query(client, restored_collection_name, filter="tag == 'tag_3'", output_fields=["count(*)"])
        assert res[0]["count(*)"] == 100  # 500/5 = 100 rows with tag='tag_3'

        # Cleanup
        self.drop_snapshot(client, snapshot_name, collection_name)
        self.drop_collection(client, restored_collection_name)


class TestMilvusClientSnapshotCollectionProperties(TestMilvusClientSnapshotBase):
    """
    L2 Test - Snapshot with collection properties testing
    Tests snapshot functionality with various collection configurations
    """

    @pytest.mark.tags(CaseLabel.L2)
    def test_snapshot_with_collection_description(self):
        """
        target: test snapshot preserves collection description
        method: create collection with description, snapshot and restore
        expected: collection description should be preserved
        """
        client = self._client()
        collection_name = cf.gen_collection_name_by_testcase_name()
        snapshot_name = cf.gen_unique_str(prefix)
        restored_collection_name = cf.gen_unique_str(prefix + "_restored")

        description = "Test collection for snapshot with description preservation"

        schema, _ = self.create_schema(client, enable_dynamic_field=False, auto_id=False, description=description)
        schema.add_field("id", DataType.INT64, is_primary=True)
        schema.add_field("vector", DataType.FLOAT_VECTOR, dim=default_dim)

        index_params, _ = self.prepare_index_params(client)
        index_params.add_index("vector", metric_type="COSINE")

        self.create_collection(client, collection_name, schema=schema, index_params=index_params)

        rng = np.random.default_rng(seed=19530)
        rows = [{"id": i, "vector": list(rng.random(default_dim))} for i in range(100)]
        self.insert(client, collection_name, rows)
        self.flush(client, collection_name)

        # Create snapshot and restore
        self.create_snapshot(client, snapshot_name, collection_name)
        job_id, _ = self.restore_snapshot(client, snapshot_name, collection_name, restored_collection_name)
        wait_for_restore_complete(self, client, job_id)

        # Verify description is preserved
        desc, _ = self.describe_collection(client, restored_collection_name)
        assert desc.get("description") == description, (
            f"Description should be preserved, got: {desc.get('description')}"
        )

        # Cleanup
        self.drop_snapshot(client, snapshot_name, collection_name)
        self.drop_collection(client, restored_collection_name)

    @pytest.mark.tags(CaseLabel.L2)
    def test_snapshot_with_num_shards(self):
        """
        target: test snapshot preserves number of shards
        method: create collection with specific shard count, snapshot and restore
        expected: shard configuration should be preserved
        """
        client = self._client()
        collection_name = cf.gen_collection_name_by_testcase_name()
        snapshot_name = cf.gen_unique_str(prefix)
        restored_collection_name = cf.gen_unique_str(prefix + "_restored")

        num_shards = 4

        schema, _ = self.create_schema(client, enable_dynamic_field=False, auto_id=False)
        schema.add_field("id", DataType.INT64, is_primary=True)
        schema.add_field("vector", DataType.FLOAT_VECTOR, dim=default_dim)

        index_params, _ = self.prepare_index_params(client)
        index_params.add_index("vector", metric_type="COSINE")

        self.create_collection(client, collection_name, schema=schema, index_params=index_params, num_shards=num_shards)

        rng = np.random.default_rng(seed=19530)
        rows = [{"id": i, "vector": list(rng.random(default_dim))} for i in range(100)]
        self.insert(client, collection_name, rows)
        self.flush(client, collection_name)

        # Verify original shard count
        desc, _ = self.describe_collection(client, collection_name)
        original_shards = desc.get("num_shards") or desc.get("shards_num")
        log.info(f"Original collection shards: {original_shards}")

        # Create snapshot and restore
        self.create_snapshot(client, snapshot_name, collection_name)
        job_id, _ = self.restore_snapshot(client, snapshot_name, collection_name, restored_collection_name)
        wait_for_restore_complete(self, client, job_id)

        # Verify shard count is preserved
        desc, _ = self.describe_collection(client, restored_collection_name)
        restored_shards = desc.get("num_shards") or desc.get("shards_num")
        log.info(f"Restored collection shards: {restored_shards}")
        assert restored_shards == num_shards, f"Shard count should be {num_shards}, got: {restored_shards}"

        # Cleanup
        self.drop_snapshot(client, snapshot_name, collection_name)
        self.drop_collection(client, restored_collection_name)

    @pytest.mark.tags(CaseLabel.L2)
    def test_snapshot_with_consistency_level(self):
        """
        target: test snapshot preserves consistency level
        method: create collection with specific consistency level, snapshot and restore
        expected: consistency level should be preserved
        """
        client = self._client()
        collection_name = cf.gen_collection_name_by_testcase_name()
        snapshot_name = cf.gen_unique_str(prefix)
        restored_collection_name = cf.gen_unique_str(prefix + "_restored")

        schema, _ = self.create_schema(client, enable_dynamic_field=False, auto_id=False)
        schema.add_field("id", DataType.INT64, is_primary=True)
        schema.add_field("vector", DataType.FLOAT_VECTOR, dim=default_dim)

        index_params, _ = self.prepare_index_params(client)
        index_params.add_index("vector", metric_type="COSINE")

        # Create collection with Bounded consistency
        self.create_collection(
            client, collection_name, schema=schema, index_params=index_params, consistency_level="Bounded"
        )

        rng = np.random.default_rng(seed=19530)
        rows = [{"id": i, "vector": list(rng.random(default_dim))} for i in range(100)]
        self.insert(client, collection_name, rows)
        self.flush(client, collection_name)

        # Get original consistency level
        desc, _ = self.describe_collection(client, collection_name)
        original_consistency = desc.get("consistency_level")
        log.info(f"Original consistency level: {original_consistency}")

        # Create snapshot and restore
        self.create_snapshot(client, snapshot_name, collection_name)
        job_id, _ = self.restore_snapshot(client, snapshot_name, collection_name, restored_collection_name)
        wait_for_restore_complete(self, client, job_id)

        # Verify consistency level is preserved
        desc, _ = self.describe_collection(client, restored_collection_name)
        restored_consistency = desc.get("consistency_level")
        log.info(f"Restored consistency level: {restored_consistency}")
        # Consistency level should be preserved or default
        assert restored_consistency is not None

        # Cleanup
        self.drop_snapshot(client, snapshot_name, collection_name)
        self.drop_collection(client, restored_collection_name)

    @pytest.mark.tags(CaseLabel.L2)
    def test_snapshot_with_partition_key(self):
        """
        target: test snapshot preserves partition key configuration
        method: create collection with partition key, snapshot and restore
        expected: partition key field should be preserved
        """
        client = self._client()
        collection_name = cf.gen_collection_name_by_testcase_name()
        snapshot_name = cf.gen_unique_str(prefix)
        restored_collection_name = cf.gen_unique_str(prefix + "_restored")

        schema, _ = self.create_schema(client, enable_dynamic_field=False, auto_id=False)
        schema.add_field("id", DataType.INT64, is_primary=True)
        schema.add_field("vector", DataType.FLOAT_VECTOR, dim=default_dim)
        schema.add_field("category", DataType.INT64, is_partition_key=True)

        index_params, _ = self.prepare_index_params(client)
        index_params.add_index("vector", metric_type="COSINE")

        self.create_collection(client, collection_name, schema=schema, index_params=index_params, num_partitions=16)

        rng = np.random.default_rng(seed=19530)
        rows = [
            {
                "id": i,
                "vector": list(rng.random(default_dim)),
                "category": i % 100,
            }
            for i in range(500)
        ]
        self.insert(client, collection_name, rows)
        self.flush(client, collection_name)

        # Create snapshot and restore
        self.create_snapshot(client, snapshot_name, collection_name)
        job_id, _ = self.restore_snapshot(client, snapshot_name, collection_name, restored_collection_name)
        wait_for_restore_complete(self, client, job_id)

        # Verify partition key is preserved in schema
        desc, _ = self.describe_collection(client, restored_collection_name)
        fields = desc.get("fields", [])
        category_field = [f for f in fields if f.get("name") == "category"]
        assert len(category_field) == 1
        assert category_field[0].get("is_partition_key"), "Partition key should be preserved"

        # Verify data
        self.load_collection(client, restored_collection_name)
        res, _ = self.query(client, restored_collection_name, filter="id >= 0", output_fields=["count(*)"])
        assert res[0]["count(*)"] == 500

        # Cleanup
        self.drop_snapshot(client, snapshot_name, collection_name)
        self.drop_collection(client, restored_collection_name)


class TestMilvusClientSnapshotDataOperationsExtended(TestMilvusClientSnapshotBase):
    """
    L2 Test - Snapshot after various data operations
    Tests snapshot functionality after insert, upsert, delete, compact, etc.
    """

    @pytest.mark.tags(CaseLabel.L2)
    def test_snapshot_after_upsert(self):
        """
        target: test snapshot after upsert operations
        method: insert -> upsert (update existing + insert new) -> snapshot -> restore
        expected: restored data should reflect upsert operations
        """
        client = self._client()
        collection_name = cf.gen_collection_name_by_testcase_name()
        snapshot_name = cf.gen_unique_str(prefix)
        restored_collection_name = cf.gen_unique_str(prefix + "_restored")

        self.create_collection(client, collection_name, default_dim)
        rng = np.random.default_rng(seed=19530)

        # Initial insert: ids 0-99
        rows = [
            {
                default_primary_key_field_name: i,
                default_vector_field_name: list(rng.random(default_dim)),
                default_float_field_name: float(i),
                default_string_field_name: f"original_{i}",
            }
            for i in range(100)
        ]
        self.insert(client, collection_name, rows)
        self.flush(client, collection_name)

        # Upsert: update ids 50-99 and insert ids 100-149
        upsert_rows = [
            {
                default_primary_key_field_name: i,
                default_vector_field_name: list(rng.random(default_dim)),
                default_float_field_name: float(i * 10),  # Updated value
                default_string_field_name: f"updated_{i}",
            }
            for i in range(50, 150)
        ]
        self.upsert(client, collection_name, upsert_rows)
        self.flush(client, collection_name)

        # Create snapshot
        self.create_snapshot(client, snapshot_name, collection_name)

        # Restore
        job_id, _ = self.restore_snapshot(client, snapshot_name, collection_name, restored_collection_name)
        wait_for_restore_complete(self, client, job_id)

        # Verify
        self.load_collection(client, restored_collection_name)

        # Total count should be 150 (0-149)
        res, _ = self.query(client, restored_collection_name, filter="id >= 0", output_fields=["count(*)"])
        assert res[0]["count(*)"] == 150, f"Expected 150 rows, got {res[0]['count(*)']}"

        # Check original data (0-49) unchanged
        res, _ = self.query(client, restored_collection_name, filter="id == 25", output_fields=["float", "varchar"])
        assert res[0]["float"] == 25.0
        assert res[0]["varchar"] == "original_25"

        # Check updated data (50-99)
        res, _ = self.query(client, restored_collection_name, filter="id == 75", output_fields=["float", "varchar"])
        assert res[0]["float"] == 750.0  # Updated value
        assert res[0]["varchar"] == "updated_75"

        # Check new data (100-149)
        res, _ = self.query(client, restored_collection_name, filter="id == 125", output_fields=["float", "varchar"])
        assert res[0]["float"] == 1250.0
        assert res[0]["varchar"] == "updated_125"

        # Cleanup
        self.drop_snapshot(client, snapshot_name, collection_name)
        self.drop_collection(client, restored_collection_name)

    @pytest.mark.tags(CaseLabel.L2)
    def test_snapshot_after_compact(self):
        """
        target: test snapshot after compact operations
        method: insert -> delete -> compact -> snapshot -> restore
        expected: restored data should reflect compacted state
        """
        client = self._client()
        collection_name = cf.gen_collection_name_by_testcase_name()
        snapshot_name = cf.gen_unique_str(prefix)
        restored_collection_name = cf.gen_unique_str(prefix + "_restored")

        self.create_collection(client, collection_name, default_dim)
        rng = np.random.default_rng(seed=19530)

        # Insert data
        rows = [
            {
                default_primary_key_field_name: i,
                default_vector_field_name: list(rng.random(default_dim)),
            }
            for i in range(1000)
        ]
        self.insert(client, collection_name, rows)
        self.flush(client, collection_name)

        # Delete some data
        self.load_collection(client, collection_name)
        self.delete(client, collection_name, filter="id < 300")
        self.flush(client, collection_name)

        # Trigger compaction
        compact_res, _ = self.compact(client, collection_name)
        log.info(f"Compaction triggered: {compact_res}")

        # Wait for compaction to complete
        time.sleep(10)

        # Create snapshot after compaction
        self.create_snapshot(client, snapshot_name, collection_name)

        # Restore
        job_id, _ = self.restore_snapshot(client, snapshot_name, collection_name, restored_collection_name)
        wait_for_restore_complete(self, client, job_id)

        # Verify data count (should be 700: 1000 - 300 deleted)
        self.load_collection(client, restored_collection_name)
        res, _ = self.query(client, restored_collection_name, filter="id >= 0", output_fields=["count(*)"])
        assert res[0]["count(*)"] == 700, f"Expected 700 rows, got {res[0]['count(*)']}"

        # Verify deleted data is not present
        res, _ = self.query(client, restored_collection_name, filter="id < 300", output_fields=["count(*)"])
        assert res[0]["count(*)"] == 0, "Deleted data should not be present"

        # Cleanup
        self.drop_snapshot(client, snapshot_name, collection_name)
        self.drop_collection(client, restored_collection_name)

    @pytest.mark.tags(CaseLabel.L2)
    def test_snapshot_after_reindex(self):
        """
        target: test snapshot after reindex operations
        method: create index -> snapshot -> drop index -> create different index -> snapshot
        expected: both snapshots should have their respective index configurations
        """
        client = self._client()
        collection_name = cf.gen_collection_name_by_testcase_name()
        snapshot_name_1 = cf.gen_unique_str(prefix + "_hnsw")
        snapshot_name_2 = cf.gen_unique_str(prefix + "_ivf")
        restored_collection_name_1 = cf.gen_unique_str(prefix + "_restored_hnsw")
        restored_collection_name_2 = cf.gen_unique_str(prefix + "_restored_ivf")

        # Create collection with HNSW index
        schema, _ = self.create_schema(client, enable_dynamic_field=False, auto_id=False)
        schema.add_field("id", DataType.INT64, is_primary=True)
        schema.add_field("vector", DataType.FLOAT_VECTOR, dim=default_dim)

        index_params, _ = self.prepare_index_params(client)
        index_params.add_index(
            "vector", metric_type="COSINE", index_type="HNSW", params={"M": 16, "efConstruction": 200}
        )

        self.create_collection(client, collection_name, schema=schema, index_params=index_params)

        rng = np.random.default_rng(seed=19530)
        rows = [{"id": i, "vector": list(rng.random(default_dim))} for i in range(500)]
        self.insert(client, collection_name, rows)
        self.flush(client, collection_name)

        # Snapshot 1: with HNSW index
        self.create_snapshot(client, snapshot_name_1, collection_name)
        log.info("Created snapshot with HNSW index")

        # Drop existing index
        self.release_collection(client, collection_name)
        self.drop_index(client, collection_name, "vector")

        # Create new IVF_FLAT index
        new_index_params, _ = self.prepare_index_params(client)
        new_index_params.add_index("vector", metric_type="L2", index_type="IVF_FLAT", params={"nlist": 128})
        self.create_index(client, collection_name, new_index_params)
        log.info("Reindexed with IVF_FLAT")

        # Snapshot 2: with IVF_FLAT index
        self.create_snapshot(client, snapshot_name_2, collection_name)
        log.info("Created snapshot with IVF_FLAT index")

        # Restore snapshot 1 (HNSW)
        job_id_1, _ = self.restore_snapshot(client, snapshot_name_1, collection_name, restored_collection_name_1)
        wait_for_restore_complete(self, client, job_id_1)

        # Restore snapshot 2 (IVF_FLAT)
        job_id_2, _ = self.restore_snapshot(client, snapshot_name_2, collection_name, restored_collection_name_2)
        wait_for_restore_complete(self, client, job_id_2)

        # Verify both collections can search
        for restored_name in [restored_collection_name_1, restored_collection_name_2]:
            self.load_collection(client, restored_name)
            search_vectors = [list(rng.random(default_dim))]
            res, _ = self.search(client, restored_name, search_vectors, limit=10, output_fields=["id"])
            assert len(res[0]) == 10, f"Search should return 10 results for {restored_name}"

        # Cleanup
        self.drop_snapshot(client, snapshot_name_1, collection_name)
        self.drop_snapshot(client, snapshot_name_2, collection_name)
        self.drop_collection(client, restored_collection_name_1)
        self.drop_collection(client, restored_collection_name_2)

    @pytest.mark.tags(CaseLabel.L2)
    def test_snapshot_after_multiple_inserts(self):
        """
        target: test snapshot after multiple insert operations (multiple segments)
        method: insert batch1 -> flush -> insert batch2 -> flush -> snapshot -> restore
        expected: all data from multiple segments should be preserved
        """
        client = self._client()
        collection_name = cf.gen_collection_name_by_testcase_name()
        snapshot_name = cf.gen_unique_str(prefix)
        restored_collection_name = cf.gen_unique_str(prefix + "_restored")

        self.create_collection(client, collection_name, default_dim)
        rng = np.random.default_rng(seed=19530)

        total_rows = 0
        # Insert multiple batches to create multiple segments
        for batch in range(5):
            rows = [
                {
                    default_primary_key_field_name: i + batch * 200,
                    default_vector_field_name: list(rng.random(default_dim)),
                }
                for i in range(200)
            ]
            self.insert(client, collection_name, rows)
            self.flush(client, collection_name)
            total_rows += 200
            log.info(f"Inserted batch {batch + 1}, total rows: {total_rows}")

        # Create snapshot
        self.create_snapshot(client, snapshot_name, collection_name)

        # Restore
        job_id, _ = self.restore_snapshot(client, snapshot_name, collection_name, restored_collection_name)
        wait_for_restore_complete(self, client, job_id)

        # Verify all data
        self.load_collection(client, restored_collection_name)
        res, _ = self.query(client, restored_collection_name, filter="id >= 0", output_fields=["count(*)"])
        assert res[0]["count(*)"] == total_rows, f"Expected {total_rows} rows, got {res[0]['count(*)']}"

        # Verify data range
        res, _ = self.query(client, restored_collection_name, filter="id >= 0", output_fields=["id"])
        ids = sorted([r["id"] for r in res])
        assert ids == list(range(total_rows)), "All IDs should be present"

        # Cleanup
        self.drop_snapshot(client, snapshot_name, collection_name)
        self.drop_collection(client, restored_collection_name)

    @pytest.mark.tags(CaseLabel.L2)
    def test_snapshot_after_mixed_operations(self):
        """
        target: test snapshot after mixed operations (insert, delete, upsert)
        method: insert -> delete some -> upsert some -> snapshot -> restore
        expected: final state should reflect all operations
        """
        client = self._client()
        collection_name = cf.gen_collection_name_by_testcase_name()
        snapshot_name = cf.gen_unique_str(prefix)
        restored_collection_name = cf.gen_unique_str(prefix + "_restored")

        self.create_collection(client, collection_name, default_dim)
        rng = np.random.default_rng(seed=19530)

        # Step 1: Initial insert (0-199)
        rows = [
            {
                default_primary_key_field_name: i,
                default_vector_field_name: list(rng.random(default_dim)),
                default_string_field_name: f"original_{i}",
            }
            for i in range(200)
        ]
        self.insert(client, collection_name, rows)
        self.flush(client, collection_name)
        log.info("Initial insert: 200 rows (0-199)")

        # Step 2: Delete some rows (0-49)
        self.load_collection(client, collection_name)
        self.delete(client, collection_name, filter="id < 50")
        self.flush(client, collection_name)
        log.info("Deleted rows 0-49")

        # Step 3: Upsert (update 100-149, insert 200-249)
        upsert_rows = [
            {
                default_primary_key_field_name: i,
                default_vector_field_name: list(rng.random(default_dim)),
                default_string_field_name: f"upserted_{i}",
            }
            for i in range(100, 250)
        ]
        self.upsert(client, collection_name, upsert_rows)
        self.flush(client, collection_name)
        log.info("Upserted rows 100-249 (update 100-149, insert 200-249)")

        # Create snapshot
        self.create_snapshot(client, snapshot_name, collection_name)

        # Restore
        job_id, _ = self.restore_snapshot(client, snapshot_name, collection_name, restored_collection_name)
        wait_for_restore_complete(self, client, job_id)

        # Verify final state
        self.load_collection(client, restored_collection_name)

        # Expected: rows 50-249 = 200 rows
        res, _ = self.query(client, restored_collection_name, filter="id >= 0", output_fields=["count(*)"])
        assert res[0]["count(*)"] == 200, f"Expected 200 rows, got {res[0]['count(*)']}"

        # Deleted rows (0-49) should not exist
        res, _ = self.query(client, restored_collection_name, filter="id < 50", output_fields=["count(*)"])
        assert res[0]["count(*)"] == 0, "Deleted rows should not exist"

        # Original rows (50-99) should have original values
        res, _ = self.query(client, restored_collection_name, filter="id == 75", output_fields=["varchar"])
        assert res[0]["varchar"] == "original_75"

        # Upserted rows (100-149) should have updated values
        res, _ = self.query(client, restored_collection_name, filter="id == 125", output_fields=["varchar"])
        assert res[0]["varchar"] == "upserted_125"

        # New rows (200-249) should exist
        res, _ = self.query(client, restored_collection_name, filter="id == 225", output_fields=["varchar"])
        assert res[0]["varchar"] == "upserted_225"

        # Cleanup
        self.drop_snapshot(client, snapshot_name, collection_name)
        self.drop_collection(client, restored_collection_name)

    @pytest.mark.tags(CaseLabel.L2)
    def test_snapshot_with_clustering_compaction(self):
        """
        target: test snapshot after clustering compaction
        method: insert data -> clustering compact -> snapshot -> restore
        expected: data should be preserved after clustering compaction
        """
        client = self._client()
        collection_name = cf.gen_collection_name_by_testcase_name()
        snapshot_name = cf.gen_unique_str(prefix)
        restored_collection_name = cf.gen_unique_str(prefix + "_restored")

        # Create collection with clustering key
        schema, _ = self.create_schema(client, enable_dynamic_field=False, auto_id=False)
        schema.add_field("id", DataType.INT64, is_primary=True)
        schema.add_field("vector", DataType.FLOAT_VECTOR, dim=default_dim)
        schema.add_field("category", DataType.INT64, is_clustering_key=True)

        index_params, _ = self.prepare_index_params(client)
        index_params.add_index("vector", metric_type="COSINE")

        self.create_collection(client, collection_name, schema=schema, index_params=index_params)

        rng = np.random.default_rng(seed=19530)
        # Insert data with categories
        rows = [
            {
                "id": i,
                "vector": list(rng.random(default_dim)),
                "category": i % 10,
            }
            for i in range(1000)
        ]
        self.insert(client, collection_name, rows)
        self.flush(client, collection_name)

        # Trigger clustering compaction if the server accepts it.
        compact_res, is_succ = self.compact(
            client, collection_name, is_clustering=True, check_task=CheckTasks.check_nothing
        )
        if is_succ:
            log.info(f"Clustering compaction triggered: {compact_res}")
            time.sleep(15)  # Wait for compaction
        else:
            log.warning(f"Clustering compaction may not be supported: {compact_res}")

        # Create snapshot
        self.create_snapshot(client, snapshot_name, collection_name)

        # Restore
        job_id, _ = self.restore_snapshot(client, snapshot_name, collection_name, restored_collection_name)
        wait_for_restore_complete(self, client, job_id)

        # Verify data
        self.load_collection(client, restored_collection_name)
        res, _ = self.query(client, restored_collection_name, filter="id >= 0", output_fields=["count(*)"])
        assert res[0]["count(*)"] == 1000, f"Expected 1000 rows, got {res[0]['count(*)']}"

        # Verify category data integrity
        for cat in range(10):
            res, _ = self.query(
                client, restored_collection_name, filter=f"category == {cat}", output_fields=["count(*)"]
            )
            assert res[0]["count(*)"] == 100, f"Category {cat} should have 100 rows"

        # Cleanup
        self.drop_snapshot(client, snapshot_name, collection_name)
        self.drop_collection(client, restored_collection_name)

    @pytest.mark.tags(CaseLabel.L2)
    def test_snapshot_with_dynamic_field(self):
        """
        target: test snapshot with dynamic field data
        method: create collection with enable_dynamic_field=True, insert data with extra fields
        expected: dynamic fields should be preserved after snapshot restore
        """
        client = self._client()
        collection_name = cf.gen_collection_name_by_testcase_name()
        snapshot_name = cf.gen_unique_str(prefix)
        restored_collection_name = cf.gen_unique_str(prefix + "_restored")

        # Create collection with dynamic field enabled
        schema, _ = self.create_schema(client, enable_dynamic_field=True, auto_id=False)
        schema.add_field("id", DataType.INT64, is_primary=True)
        schema.add_field("vector", DataType.FLOAT_VECTOR, dim=default_dim)

        index_params, _ = self.prepare_index_params(client)
        index_params.add_index("vector", metric_type="COSINE")

        self.create_collection(client, collection_name, schema=schema, index_params=index_params)

        rng = np.random.default_rng(seed=19530)
        # Insert data with dynamic fields
        rows = [
            {
                "id": i,
                "vector": list(rng.random(default_dim)),
                "dynamic_str": f"dynamic_{i}",
                "dynamic_int": i * 100,
                "dynamic_float": float(i * 0.5),
                "dynamic_bool": i % 2 == 0,
            }
            for i in range(100)
        ]
        self.insert(client, collection_name, rows)
        self.flush(client, collection_name)

        # Create snapshot and restore
        self.create_snapshot(client, snapshot_name, collection_name)
        job_id, _ = self.restore_snapshot(client, snapshot_name, collection_name, restored_collection_name)
        wait_for_restore_complete(self, client, job_id)

        # Verify dynamic field data
        self.load_collection(client, restored_collection_name)
        res, _ = self.query(
            client,
            restored_collection_name,
            filter="id == 50",
            output_fields=["id", "dynamic_str", "dynamic_int", "dynamic_float", "dynamic_bool"],
        )
        assert len(res) == 1
        assert res[0]["dynamic_str"] == "dynamic_50"
        assert res[0]["dynamic_int"] == 5000
        assert abs(res[0]["dynamic_float"] - 25.0) < 1e-5
        assert res[0]["dynamic_bool"] is True

        # Verify all data count
        res, _ = self.query(client, restored_collection_name, filter="id >= 0", output_fields=["count(*)"])
        assert res[0]["count(*)"] == 100

        # Cleanup
        self.drop_snapshot(client, snapshot_name, collection_name)
        self.drop_collection(client, restored_collection_name)


class TestMilvusClientSnapshotConcurrency(TestMilvusClientSnapshotBase):
    """
    Test concurrent operations for snapshot feature.

    Key scenarios tested:
    - Concurrent snapshot creation with same name
    - Snapshot consistency during concurrent writes
    - Concurrent restore operations from same snapshot
    - Competing restores to the same target collection
    """

    @pytest.mark.tags(CaseLabel.L2)
    def test_snapshot_concurrent_create_same_name(self):
        """
        target: verify only one concurrent create with same name succeeds
        method: create snapshots with same name in parallel threads
        expected: exactly one succeeds, others fail with "already exists"
        """
        client = self._client()
        collection_name = cf.gen_collection_name_by_testcase_name()
        snapshot_name = cf.gen_unique_str(prefix)

        self.create_collection(client, collection_name, default_dim)

        results = []
        errors = []

        def create_snapshot_thread():
            res, is_succ = self.create_snapshot(
                client,
                snapshot_name,
                collection_name,
                check_task=CheckTasks.check_nothing,
            )
            if is_succ:
                results.append("success")
            else:
                errors.append(str(res))

        # Start multiple threads
        threads = [threading.Thread(target=create_snapshot_thread) for _ in range(5)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()

        log.info(f"Successes: {len(results)}, Errors: {len(errors)}")
        log.info(f"Error messages: {errors}")

        # Exactly one should succeed
        assert len(results) == 1, f"Expected 1 success, got {len(results)}"

        # Others should fail with "already exists" type error
        for err in errors:
            assert "exist" in err.lower() or "duplicate" in err.lower(), f"Unexpected error: {err}"

        # Cleanup
        self.drop_snapshot(client, snapshot_name, collection_name)

    @pytest.mark.tags(CaseLabel.L2)
    def test_snapshot_captures_consistent_point_in_time(self):
        """
        target: verify snapshot captures consistent point-in-time state
        method: create snapshot while data is being inserted concurrently
        expected: snapshot should contain a consistent subset of data
        """
        client = self._client()
        collection_name = cf.gen_collection_name_by_testcase_name()
        snapshot_name = cf.gen_unique_str(prefix)

        self.create_collection(client, collection_name, default_dim)
        rng = np.random.default_rng(seed=19530)

        # Insert initial data
        rows = [
            {
                default_primary_key_field_name: i,
                default_vector_field_name: list(rng.random(default_dim)),
            }
            for i in range(1000)
        ]
        self.insert(client, collection_name, rows)
        self.flush(client, collection_name)

        # Flag to control insert thread
        stop_inserting = threading.Event()
        insert_count = [1000]  # Track inserted count

        def insert_thread():
            nonlocal insert_count
            batch_id = 0
            while not stop_inserting.is_set():
                batch_rows = [
                    {
                        default_primary_key_field_name: 10000 + batch_id * 100 + i,
                        default_vector_field_name: list(rng.random(default_dim)),
                    }
                    for i in range(100)
                ]
                _, is_succ = self.insert(client, collection_name, batch_rows, check_task=CheckTasks.check_nothing)
                if is_succ:
                    insert_count[0] += 100
                    batch_id += 1
                else:
                    log.warning("Insert failed during concurrent snapshot capture")
                time.sleep(0.1)

        # Start insert thread
        inserter = threading.Thread(target=insert_thread)
        inserter.start()

        # Wait a bit then create snapshot
        time.sleep(0.5)
        self.create_snapshot(client, snapshot_name, collection_name)

        # Stop inserting
        stop_inserting.set()
        inserter.join()

        # Get snapshot info
        info, _ = self.describe_snapshot(client, snapshot_name, collection_name)
        log.info(f"Snapshot created at ts: {info.create_ts}")
        log.info(f"Total inserted: {insert_count[0]}")

        # Restore and verify consistency
        restored_name = cf.gen_unique_str(prefix + "_restored")
        job_id, _ = self.restore_snapshot(client, snapshot_name, collection_name, restored_name)
        wait_for_restore_complete(self, client, job_id)

        self.load_collection(client, restored_name)
        res, _ = self.query(client, restored_name, filter="id >= 0", output_fields=["count(*)"])
        restored_count = res[0]["count(*)"]

        log.info(f"Restored count: {restored_count}")

        # Snapshot should have at least initial data
        assert restored_count >= 1000, f"Should have at least 1000 rows, got {restored_count}"

        # Snapshot should not have more than total inserted at snapshot time
        # (may have less due to unflushed data)
        assert restored_count <= insert_count[0], (
            f"Should not exceed total inserted: {restored_count} > {insert_count[0]}"
        )

        # Cleanup
        self.drop_snapshot(client, snapshot_name, collection_name)
        self.drop_collection(client, restored_name)

    @pytest.mark.tags(CaseLabel.L2)
    def test_concurrent_restore_same_snapshot(self):
        """
        target: verify multiple concurrent restores of same snapshot
        method: start multiple restore jobs simultaneously from different threads
        expected: all restores should complete successfully with correct data
        """
        client = self._client()
        collection_name = cf.gen_collection_name_by_testcase_name()
        snapshot_name = cf.gen_unique_str(prefix)

        self.create_collection(client, collection_name, default_dim)
        rng = np.random.default_rng(seed=19530)
        rows = [
            {
                default_primary_key_field_name: i,
                default_vector_field_name: list(rng.random(default_dim)),
            }
            for i in range(500)
        ]
        self.insert(client, collection_name, rows)
        self.flush(client, collection_name)

        self.create_snapshot(client, snapshot_name, collection_name)

        # Start concurrent restores
        job_ids = []
        restored_names = []
        lock = threading.Lock()

        def restore_thread(idx):
            restored_name = cf.gen_unique_str(prefix + f"_concurrent_{idx}")
            job_id, is_succ = self.restore_snapshot(
                client,
                snapshot_name,
                collection_name,
                restored_name,
                check_task=CheckTasks.check_nothing,
            )
            if is_succ:
                with lock:
                    job_ids.append(job_id)
                    restored_names.append(restored_name)
            else:
                log.error(f"Restore {idx} failed: {job_id}")

        threads = [threading.Thread(target=restore_thread, args=(i,)) for i in range(3)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()

        # Wait for all to complete
        for job_id in job_ids:
            wait_for_restore_complete(self, client, job_id, timeout=120)

        # Verify all restored collections
        for name in restored_names:
            self.load_collection(client, name)
            res, _ = self.query(client, name, filter="id >= 0", output_fields=["count(*)"])
            assert res[0]["count(*)"] == 500, f"{name} should have 500 rows"

        # Cleanup
        self.drop_snapshot(client, snapshot_name, collection_name)
        for name in restored_names:
            self.drop_collection(client, name)

    @pytest.mark.tags(CaseLabel.L2)
    def test_concurrent_restore_same_target(self):
        """
        target: reject competing restores to the same database and collection
        method: release two restore RPCs together, then inspect jobs and data
        expected: one success, one target-exists error, one job, unchanged data
        """
        client = self._client()
        collection_name = cf.gen_collection_name_by_testcase_name()
        snapshot_name = cf.gen_unique_str(prefix)
        restored_name = cf.gen_unique_str(prefix + "_same_target")
        self.create_collection(client, collection_name, default_dim)
        rng = np.random.default_rng(seed=19530)
        rows = [
            {
                "id": i,
                "vector": rng.random(default_dim).astype(np.float32).tolist(),
                "value": i * 3,
                "tag": f"row_{i}",
                "active": i % 2 == 0,
            }
            for i in range(256)
        ]
        self.insert(client, collection_name, rows)
        self.flush(client, collection_name)
        self.create_snapshot(client, snapshot_name, collection_name)
        # Register the target even if an assertion or RPC fails after creation.
        self.tear_down_collection_names.append(restored_name)
        start = threading.Barrier(2)

        def restore():
            start.wait(timeout=10)
            try:
                return client.restore_snapshot(
                    snapshot_name,
                    collection_name,
                    restored_name,
                    target_db_name="default",
                    timeout=120,
                )
            except MilvusException as exc:
                return exc

        try:
            with ThreadPoolExecutor(max_workers=2) as executor:
                futures = [executor.submit(restore) for _ in range(2)]
                results = [future.result(timeout=150) for future in futures]
            job_ids = [result for result in results if isinstance(result, int) and result > 0]
            errors = [result for result in results if isinstance(result, MilvusException)]
            # Let every accepted job finish, including duplicate jobs on a buggy
            # server, so the snapshot pin is released before cleanup.
            for job_id in job_ids:
                wait_for_restore_complete(self, client, job_id, timeout=120)
            assert len(job_ids) == 1 and len(errors) == 1, f"Unexpected restore results: {results}"
            assert errors[0].code == 1100, f"Unexpected restore error: {errors[0]}"
            assert "already exists" in errors[0].message and restored_name in errors[0].message

            jobs, _ = self.list_restore_snapshot_jobs(client, collection_name=restored_name)
            assert [job.job_id for job in jobs] == job_ids, f"Unexpected restore jobs: {jobs}"
            self.load_collection(client, restored_name)
            count, _ = self.query(client, restored_name, filter="", output_fields=["count(*)"])
            assert count[0]["count(*)"] == len(rows)
            restored, _ = self.query(
                client,
                restored_name,
                filter="id >= 0",
                output_fields=["id", "vector", "value", "tag", "active"],
                limit=len(rows),
            )
            assert len(restored) == len(rows)
            assert {row["id"] for row in restored} == set(range(len(rows)))
            for row in restored:
                expected = rows[row["id"]]
                for field in ("value", "tag", "active"):
                    assert row[field] == expected[field], f"Mismatch at id={row['id']}, field={field}"
                np.testing.assert_allclose(row["vector"], expected["vector"], rtol=1e-6, atol=1e-7)
        finally:
            self.drop_snapshot(client, snapshot_name, collection_name)


class TestMilvusClientSnapshotLifecycle(TestMilvusClientSnapshotBase):
    """
    Test snapshot + collection lifecycle management edge cases.

    Covers race conditions and interactions between snapshot operations
    and collection lifecycle operations (drop, rename, cross-db restore).
    """

    @pytest.mark.tags(CaseLabel.L2)
    def test_snapshot_drop_target_collection_during_restore(self):
        """
        target: test dropping the target collection while restore is still in progress
        method: start restore -> immediately drop the target collection -> check restore state
        expected: restore job should eventually fail; no resource leak
        """
        client = self._client()
        collection_name = cf.gen_collection_name_by_testcase_name()
        snapshot_name = cf.gen_unique_str(prefix)
        restored_collection_name = cf.gen_unique_str(prefix + "_restored")

        # 1. Create collection with data and snapshot
        self.create_collection(client, collection_name, default_dim)
        rng = np.random.default_rng(seed=19530)
        rows = [
            {
                default_primary_key_field_name: i,
                default_vector_field_name: list(rng.random(default_dim)),
            }
            for i in range(default_nb)
        ]
        self.insert(client, collection_name, rows)
        self.flush(client, collection_name)
        self.create_snapshot(client, snapshot_name, collection_name)

        # 2. Start restore
        job_id, _ = self.restore_snapshot(client, snapshot_name, collection_name, restored_collection_name)

        # 3. Immediately drop the target collection while restore is in progress
        drop_res, is_succ = self.drop_collection(
            client,
            restored_collection_name,
            timeout=30,
            check_task=CheckTasks.check_nothing,
        )
        if not is_succ:
            log.info(f"Drop target collection during restore: {drop_res}")

        # 4. Wait and check restore state - should eventually reach terminal state
        timeout = 120
        start_time = time.time()
        final_state = None
        while time.time() - start_time < timeout:
            state, _ = self.get_restore_snapshot_state(client, job_id)
            final_state = state.state
            if final_state in ("RestoreSnapshotCompleted", "RestoreSnapshotFailed"):
                break
            time.sleep(2)

        log.info(f"Restore final state after dropping target collection: {final_state}")
        # The restore should reach a terminal state (not hang forever)
        assert final_state in ("RestoreSnapshotCompleted", "RestoreSnapshotFailed"), (
            f"Restore job should reach terminal state, got: {final_state}"
        )

        # 5. Log collection state for diagnostics (existence is timing-dependent)
        collections, _ = self.list_collections(client)
        log.info(f"Collections after race (target may or may not exist): {collections}")

        # Cleanup
        self.drop_snapshot(client, snapshot_name, collection_name)
        self.drop_collection(
            client,
            restored_collection_name,
            timeout=30,
            check_task=CheckTasks.check_nothing,
        )

    @pytest.mark.tags(CaseLabel.L2)
    def test_snapshot_rename_source_collection(self):
        """
        target: test snapshot behavior after renaming the source collection
        method: create snapshot -> rename collection -> list/describe/restore snapshot
        expected: snapshot should still be usable; describe may show original collection name
        """
        client = self._client()
        collection_name = cf.gen_collection_name_by_testcase_name()
        new_collection_name = cf.gen_unique_str(prefix + "_renamed")
        snapshot_name = cf.gen_unique_str(prefix)
        restored_collection_name = cf.gen_unique_str(prefix + "_restored")

        # 1. Create collection with data and snapshot
        self.create_collection(client, collection_name, default_dim)
        rng = np.random.default_rng(seed=19530)
        rows = [
            {
                default_primary_key_field_name: i,
                default_vector_field_name: list(rng.random(default_dim)),
            }
            for i in range(default_nb)
        ]
        self.insert(client, collection_name, rows)
        self.flush(client, collection_name)
        self.create_snapshot(client, snapshot_name, collection_name)

        # 2. Rename source collection
        self.rename_collection(client, collection_name, new_collection_name)

        # 3. Verify snapshot is still discoverable
        # list_snapshots with old name should fail (collection no longer exists)
        error = {ct.err_code: 100, ct.err_msg: "collection not found"}
        self.list_snapshots(client, collection_name=collection_name, check_task=CheckTasks.err_res, check_items=error)

        # list_snapshots with new name should find it
        snapshots_new, _ = self.list_snapshots(client, collection_name=new_collection_name)
        log.info(f"Snapshots listed with new name '{new_collection_name}': {snapshots_new}")
        assert snapshot_name in snapshots_new, (
            f"Snapshot {snapshot_name} should be discoverable under new name '{new_collection_name}'"
        )

        # 4. Describe snapshot should still work (use new collection name)
        info, _ = self.describe_snapshot(client, snapshot_name, new_collection_name)
        assert info.name == snapshot_name
        log.info(f"Snapshot collection_name after rename: {info.collection_name}")

        # 5. Restore should still work (snapshot data is independent of collection name)
        job_id, _ = self.restore_snapshot(client, snapshot_name, new_collection_name, restored_collection_name)
        wait_for_restore_complete(self, client, job_id)

        self.load_collection(client, restored_collection_name)
        res, _ = self.query(client, restored_collection_name, filter="id >= 0", output_fields=["count(*)"])
        assert res[0]["count(*)"] == default_nb, f"Restored collection should have {default_nb} rows"

        # Cleanup
        self.drop_snapshot(client, snapshot_name, new_collection_name)
        self.drop_collection(client, new_collection_name)
        self.drop_collection(client, restored_collection_name)

    @pytest.mark.tags(CaseLabel.L2)
    def test_snapshot_create_on_restoring_collection(self):
        """
        target: test creating a snapshot on a collection that is being restored into
        method: start restore -> immediately create snapshot on the target collection
        expected: snapshot creation should either fail or capture incomplete data
        """
        client = self._client()
        collection_name = cf.gen_collection_name_by_testcase_name()
        snapshot_name = cf.gen_unique_str(prefix)
        restored_collection_name = cf.gen_unique_str(prefix + "_restored")
        snapshot_on_restored = cf.gen_unique_str(prefix + "_on_restored")

        # 1. Create collection with data and snapshot
        self.create_collection(client, collection_name, default_dim)
        rng = np.random.default_rng(seed=19530)
        rows = [
            {
                default_primary_key_field_name: i,
                default_vector_field_name: list(rng.random(default_dim)),
            }
            for i in range(default_nb)
        ]
        self.insert(client, collection_name, rows)
        self.flush(client, collection_name)
        self.create_snapshot(client, snapshot_name, collection_name)

        # 2. Start restore
        job_id, _ = self.restore_snapshot(client, snapshot_name, collection_name, restored_collection_name)

        # 3. Immediately try to create snapshot on the target collection
        snapshot_res, snapshot_created = self.create_snapshot(
            client,
            snapshot_on_restored,
            restored_collection_name,
            check_task=CheckTasks.check_nothing,
        )
        if snapshot_created:
            log.info("Snapshot on restoring collection succeeded (captured partial state)")
        else:
            log.info(f"Snapshot on restoring collection rejected: {snapshot_res}")

        # 4. Wait for restore to complete regardless
        wait_for_restore_complete(self, client, job_id, timeout=120)

        # 5. If snapshot was created during restore, verify it captured a subset of data
        if snapshot_created:
            restored_from_partial = cf.gen_unique_str(prefix + "_from_partial")
            job_id2, _ = self.restore_snapshot(
                client, snapshot_on_restored, restored_collection_name, restored_from_partial
            )
            wait_for_restore_complete(self, client, job_id2)
            self.load_collection(client, restored_from_partial)
            res, _ = self.query(client, restored_from_partial, filter="id >= 0", output_fields=["count(*)"])
            partial_count = res[0]["count(*)"]
            log.info(f"Snapshot during restore captured {partial_count} rows (original: {default_nb})")
            # Should have at most the original count (might be less if data was still copying)
            assert partial_count <= default_nb
            self.drop_collection(client, restored_from_partial)
            self.drop_snapshot(client, snapshot_on_restored, restored_collection_name)

        # Cleanup
        self.drop_snapshot(client, snapshot_name, collection_name)
        self.drop_collection(client, restored_collection_name)

    @pytest.mark.tags(CaseLabel.L2)
    def test_snapshot_restore_failure_no_resource_leak(self):
        """
        target: test that a failed restore does not leak resources
        method: restore to an existing collection (will fail) -> verify no leftover resources
        expected: restore fails cleanly, no orphan collections or jobs stuck in non-terminal state
        """
        client = self._client()
        collection_name = cf.gen_collection_name_by_testcase_name()
        snapshot_name = cf.gen_unique_str(prefix)
        existing_collection = cf.gen_unique_str(prefix + "_existing")

        # 1. Create collection with data and snapshot
        self.create_collection(client, collection_name, default_dim)
        rng = np.random.default_rng(seed=19530)
        rows = [
            {
                default_primary_key_field_name: i,
                default_vector_field_name: list(rng.random(default_dim)),
            }
            for i in range(default_nb)
        ]
        self.insert(client, collection_name, rows)
        self.flush(client, collection_name)
        self.create_snapshot(client, snapshot_name, collection_name)

        # 2. Create the target collection so restore will fail (duplicate)
        self.create_collection(client, existing_collection, default_dim)

        # 3. Restore to existing collection - should fail
        error = {ct.err_code: 1100, ct.err_msg: "already exists in database"}
        res, _ = self.restore_snapshot(
            client,
            snapshot_name,
            collection_name,
            existing_collection,
            check_task=CheckTasks.err_res,
            check_items=error,
        )
        assert res.code == error[ct.err_code], f"Unexpected restore error: {res}"

        # 4. Verify the existing collection is untouched
        self.load_collection(client, existing_collection)
        res, _ = self.query(client, existing_collection, filter="id >= 0", output_fields=["count(*)"])
        assert res[0]["count(*)"] == 0, "Existing collection should remain empty (untouched)"

        # 5. Verify snapshot is still usable after failed restore
        info, _ = self.describe_snapshot(client, snapshot_name, collection_name)
        assert info.name == snapshot_name

        # 6. Successful restore to a new collection proves no state corruption
        clean_restored = cf.gen_unique_str(prefix + "_clean")
        job_id, _ = self.restore_snapshot(client, snapshot_name, collection_name, clean_restored)
        wait_for_restore_complete(self, client, job_id)

        self.load_collection(client, clean_restored)
        res, _ = self.query(client, clean_restored, filter="id >= 0", output_fields=["count(*)"])
        assert res[0]["count(*)"] == default_nb

        # Cleanup
        self.drop_snapshot(client, snapshot_name, collection_name)
        self.drop_collection(client, existing_collection)
        self.drop_collection(client, clean_restored)

    @pytest.mark.tags(CaseLabel.L2)
    def test_snapshot_concurrent_drop_same_snapshot(self):
        """
        target: test concurrent drop of the same snapshot (idempotent)
        method: drop the same snapshot from multiple threads simultaneously
        expected: all threads should succeed (idempotent behavior), no errors
        """
        client = self._client()
        collection_name = cf.gen_collection_name_by_testcase_name()
        snapshot_name = cf.gen_unique_str(prefix)

        # 1. Create collection and snapshot
        self.create_collection(client, collection_name, default_dim)
        rng = np.random.default_rng(seed=19530)
        rows = [
            {
                default_primary_key_field_name: i,
                default_vector_field_name: list(rng.random(default_dim)),
            }
            for i in range(100)
        ]
        self.insert(client, collection_name, rows)
        self.flush(client, collection_name)
        self.create_snapshot(client, snapshot_name, collection_name)

        # 2. Concurrent drop from multiple threads
        results = []
        errors = []

        def drop_thread():
            res, is_succ = self.drop_snapshot(
                client,
                snapshot_name,
                collection_name,
                check_task=CheckTasks.check_nothing,
            )
            if is_succ:
                results.append("success")
            else:
                errors.append(str(res))

        threads = [threading.Thread(target=drop_thread) for _ in range(5)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()

        log.info(f"Concurrent drop results - successes: {len(results)}, errors: {len(errors)}")
        log.info(f"Errors: {errors}")

        # At least one thread should succeed; others may succeed (idempotent) or
        # hit transient errors (e.g., etcd write conflict under concurrent load)
        assert len(results) >= 1, "At least one concurrent drop should succeed, got 0 successes"
        assert len(results) + len(errors) == 5, "All 5 threads should have completed"

        # 3. Verify snapshot is gone
        snapshots, _ = self.list_snapshots(client, collection_name=collection_name)
        assert snapshot_name not in snapshots

    @pytest.mark.tags(CaseLabel.L1)
    @pytest.mark.skip(
        reason="Concurrent CreateSnapshot and DropCollection can leave the server "
        "retrying CreateSnapshot ack callbacks with 'no valid channel seek position'. "
        "Issue: https://github.com/milvus-io/milvus/issues/49761"
    )
    def test_snapshot_create_during_drop_source_collection(self):
        """
        target: test creating a snapshot while the source collection is being dropped
        method: insert data -> flush -> start drop collection and create snapshot concurrently
        expected: create snapshot should either succeed (before drop) or fail (after drop);
                  system should remain consistent
        """
        client = self._client()
        collection_name = cf.gen_collection_name_by_testcase_name()
        snapshot_name = cf.gen_unique_str(prefix)

        # 1. Create collection with data
        self.create_collection(client, collection_name, default_dim)
        rng = np.random.default_rng(seed=19530)
        rows = [
            {
                default_primary_key_field_name: i,
                default_vector_field_name: list(rng.random(default_dim)),
            }
            for i in range(default_nb)
        ]
        self.insert(client, collection_name, rows)
        self.flush(client, collection_name)

        # 2. Concurrently drop collection and create snapshot
        create_result = {"success": False, "error": None}
        drop_result = {"success": False, "error": None}

        def create_snapshot_thread():
            res, is_succ = self.create_snapshot(
                client,
                snapshot_name,
                collection_name,
                check_task=CheckTasks.check_nothing,
            )
            if is_succ:
                create_result["success"] = True
            else:
                create_result["error"] = str(res)

        def drop_collection_thread():
            res, is_succ = self.drop_collection(
                client,
                collection_name,
                check_task=CheckTasks.check_nothing,
            )
            if is_succ:
                drop_result["success"] = True
            else:
                drop_result["error"] = str(res)

        t1 = threading.Thread(target=create_snapshot_thread)
        t2 = threading.Thread(target=drop_collection_thread)
        t1.start()
        t2.start()
        t1.join()
        t2.join()

        log.info(f"Create snapshot: success={create_result['success']}, error={create_result['error']}")
        log.info(f"Drop collection: success={drop_result['success']}, error={drop_result['error']}")

        # 3. Verify consistent state
        # Note: with cascade delete (PR #48143), DropCollection triggers
        # DropSnapshotsByCollection, so even if snapshot creation succeeded
        # before drop, the snapshot may be cascade-deleted after drop completes.
        if create_result["success"]:
            snapshot_info, snapshot_exists = self.describe_snapshot(
                client, snapshot_name, collection_name, check_task=CheckTasks.check_nothing
            )
            if snapshot_exists:
                log.info(f"Snapshot still exists after race: {snapshot_info}")
                # Still alive - restore to verify data integrity.
                restored_name = cf.gen_unique_str(prefix + "_restored")
                job_id, _ = self.restore_snapshot(client, snapshot_name, collection_name, restored_name)
                wait_for_restore_complete(self, client, job_id)
                self.load_collection(client, restored_name)
                res, _ = self.query(client, restored_name, filter="id >= 0", output_fields=["count(*)"])
                assert res[0]["count(*)"] == default_nb
                self.drop_collection(client, restored_name)
                # Cleanup snapshot
                self.drop_snapshot(client, snapshot_name, collection_name, check_task=CheckTasks.check_nothing)
            else:
                log.info(f"Snapshot was cascade-deleted with the source collection - OK: {snapshot_info}")
        else:
            # Snapshot creation failed (drop happened first) - this is acceptable
            log.info("Snapshot creation failed because collection was dropped first - OK")

        # Drop should always succeed
        assert drop_result["success"], f"Drop collection should succeed, error: {drop_result['error']}"

    @pytest.mark.tags(CaseLabel.L2)
    def test_snapshot_restore_cross_database(self):
        """
        target: test restoring a snapshot to a different database via db_name param
        method: create snapshot in default db -> restore to target db via db_name
        expected: restored collection should be created in the target db
        note: requires pymilvus >= 2.7.0rc146 (fix: pass database context in snapshot APIs)
        """
        client = self._client()
        collection_name = cf.gen_collection_name_by_testcase_name()
        snapshot_name = cf.gen_unique_str(prefix)
        target_db = cf.gen_unique_str("test_db")
        restored_collection_name = cf.gen_unique_str(prefix + "_cross_db")

        # 1. Create collection with data in default db and snapshot
        self.create_collection(client, collection_name, default_dim)
        rng = np.random.default_rng(seed=19530)
        rows = [
            {
                default_primary_key_field_name: i,
                default_vector_field_name: list(rng.random(default_dim)),
            }
            for i in range(default_nb)
        ]
        self.insert(client, collection_name, rows)
        self.flush(client, collection_name)
        self.create_snapshot(client, snapshot_name, collection_name)

        # 2. Create target database
        self.create_database(client, target_db)

        # 3. Restore snapshot to target db via target_db_name param
        # SDK signature: restore_snapshot(snapshot_name, source_collection_name,
        #                                  target_collection_name,
        #                                  source_db_name="", target_db_name="", ...)
        job_id, _ = self.restore_snapshot(
            client,
            snapshot_name,
            collection_name,
            restored_collection_name,
            target_db_name=target_db,
        )
        wait_for_restore_complete(self, client, job_id, timeout=120)

        target_client = self._client(db_name=target_db)

        # 4. Verify collection is in target db
        target_collections, _ = self.list_collections(target_client)
        log.info(f"Collections in target db '{target_db}': {target_collections}")
        assert restored_collection_name in target_collections, (
            f"Restored collection should be in target db '{target_db}'"
        )

        # 5. Verify collection is NOT in default db
        default_collections, _ = self.list_collections(client)
        log.info(f"Collections in default db: {default_collections}")
        assert restored_collection_name not in default_collections, "Restored collection should NOT be in default db"

        # 6. Verify data integrity in target db
        self.load_collection(target_client, restored_collection_name)
        res, _ = self.query(target_client, restored_collection_name, filter="id >= 0", output_fields=["count(*)"])
        assert res[0]["count(*)"] == default_nb, f"Restored collection should have {default_nb} rows"

        # Cleanup target-db collection with the target-db client
        self.drop_collection(target_client, restored_collection_name)

        # Cleanup remaining resources in default db
        self.drop_snapshot(client, snapshot_name, collection_name)
        self.drop_collection(client, collection_name)
        self.drop_database(client, target_db)

    @pytest.mark.tags(CaseLabel.L2)
    def test_snapshot_drop_and_restore_race(self):
        """
        target: test race condition between DropSnapshot and RestoreSnapshot
        method: start restore and drop snapshot concurrently from different threads
        expected: either restore succeeds (drop blocked by ref count) or restore fails
                  (drop happened before restore registered ref); system should not hang
        """
        client = self._client()
        collection_name = cf.gen_collection_name_by_testcase_name()
        snapshot_name = cf.gen_unique_str(prefix)
        restored_collection_name = cf.gen_unique_str(prefix + "_restored")

        # 1. Create collection with data and snapshot
        self.create_collection(client, collection_name, default_dim)
        rng = np.random.default_rng(seed=19530)
        rows = [
            {
                default_primary_key_field_name: i,
                default_vector_field_name: list(rng.random(default_dim)),
            }
            for i in range(default_nb)
        ]
        self.insert(client, collection_name, rows)
        self.flush(client, collection_name)
        self.create_snapshot(client, snapshot_name, collection_name)

        # 2. Start restore and drop concurrently
        restore_result = {"job_id": None, "error": None}
        drop_result = {"success": False, "error": None}

        def restore_thread():
            # SDK positional args: (snapshot_name, source_collection_name, target_collection_name)
            res, is_succ = self.restore_snapshot(
                client,
                snapshot_name,
                collection_name,
                restored_collection_name,
                timeout=60,
                check_task=CheckTasks.check_nothing,
            )
            if is_succ:
                restore_result["job_id"] = res
            else:
                restore_result["error"] = str(res)

        def drop_thread():
            res, is_succ = self.drop_snapshot(
                client,
                snapshot_name,
                collection_name,
                timeout=60,
                check_task=CheckTasks.check_nothing,
            )
            if is_succ:
                drop_result["success"] = True
            else:
                drop_result["error"] = str(res)

        t_restore = threading.Thread(target=restore_thread, name="restore_thread")
        t_drop = threading.Thread(target=drop_thread, name="drop_thread")
        t_restore.start()
        t_drop.start()
        t_restore.join(timeout=90)
        t_drop.join(timeout=90)
        assert not t_restore.is_alive(), "restore_thread timed out"
        assert not t_drop.is_alive(), "drop_thread timed out"

        log.info(f"Restore: job_id={restore_result['job_id']}, error={restore_result['error']}")
        log.info(f"Drop: success={drop_result['success']}, error={drop_result['error']}")

        # 3. Analyze outcomes - two valid scenarios:
        #
        # Scenario A: Restore registered ref first -> drop blocked -> restore completes
        #   restore_result["job_id"] is not None, drop_result["error"] contains "is restoring"
        #
        # Scenario B: Drop succeeded first -> restore fails with "snapshot not found"
        #   drop_result["success"] is True, restore_result["error"] contains "not found"
        #
        # Scenario C: Both succeed in sequence (restore ref registered and released quickly)
        #   Both succeed - rare but possible if restore is very fast

        if restore_result["job_id"] is not None:
            # Restore started - wait for it to reach terminal state
            state = wait_for_restore_terminal(self, client, restore_result["job_id"], timeout=120)
            if state.state == "RestoreSnapshotCompleted":
                log.info("Restore completed successfully")

                # Verify data
                self.load_collection(client, restored_collection_name)
                res, _ = self.query(client, restored_collection_name, filter="id >= 0", output_fields=["count(*)"])
                assert res[0]["count(*)"] == default_nb
            else:
                log.info(f"Restore ended with: {state.reason}")

            if drop_result["error"]:
                # Scenario A: drop was blocked by active pins/restores
                # PR #48143 introduced explicit pin-based blocking:
                # "active pins exist, unpin before dropping: snapshot is pinned"
                log.info(f"Drop was blocked during restore: {drop_result['error']}")
                err_lower = drop_result["error"].lower()
                assert "pin" in err_lower or "restor" in err_lower, (
                    f"Drop error should mention pin/restore, got: {drop_result['error']}"
                )
                # Now drop should succeed or be idempotently absent if restore failed after the race.
                self.drop_snapshot(
                    client,
                    snapshot_name,
                    collection_name,
                    check_task=CheckTasks.check_nothing,
                )
            else:
                # Scenario C: drop also succeeded (restore was fast)
                log.info("Both restore and drop succeeded")
        else:
            # Scenario B: restore failed (snapshot was dropped first)
            log.info(f"Restore failed: {restore_result['error']}")
            assert drop_result["success"], "If restore failed, drop should have succeeded"

        # Verify system is in a clean state after race condition:
        # The restored collection should either not exist or be droppable
        # within a reasonable timeout. If drop_collection hangs or times out,
        # it indicates the server is stuck (e.g., broadcaster infinite retry loop).
        collections, _ = self.list_collections(client)
        if restored_collection_name in collections:
            log.info(f"Restored collection {restored_collection_name} exists, verifying it can be dropped")
            self.drop_collection(client, restored_collection_name, timeout=30)
            collections_after, _ = self.list_collections(client)
            assert restored_collection_name not in collections_after, (
                f"Restored collection {restored_collection_name} should be droppable after race condition, "
                f"but drop_collection did not remove it. Server may be stuck in infinite retry loop."
            )

        # Cleanup snapshot (idempotent)
        self.drop_snapshot(
            client,
            snapshot_name,
            collection_name,
            timeout=30,
            check_task=CheckTasks.check_nothing,
        )


class TestMilvusClientSnapshotAlias(TestMilvusClientSnapshotBase):
    """
    Test snapshot operations using collection aliases.

    Server resolves aliases via globalMetaCache.GetCollectionID() for
    create_snapshot, list_snapshots, and list_restore_snapshot_jobs.
    restore_snapshot takes a NEW collection name (not alias) as target.
    """

    def _create_collection_with_data(self, client, collection_name, nb=default_nb):
        """Helper: create collection, insert data, flush."""
        self.create_collection(client, collection_name, default_dim)
        rng = np.random.default_rng(seed=19530)
        rows = [
            {
                default_primary_key_field_name: i,
                default_vector_field_name: list(rng.random(default_dim)),
            }
            for i in range(nb)
        ]
        self.insert(client, collection_name, rows)
        self.flush(client, collection_name)

    @pytest.mark.tags(CaseLabel.L2)
    def test_snapshot_create_via_alias(self):
        """
        target: test creating a snapshot using collection alias instead of collection name
        method: create collection -> create alias -> create snapshot via alias
        expected: snapshot created successfully, describe shows real collection name
        """
        client = self._client()
        collection_name = cf.gen_collection_name_by_testcase_name()
        alias_name = cf.gen_unique_str(prefix + "_alias")
        snapshot_name = cf.gen_unique_str(prefix)

        # 1. Create collection with data
        self._create_collection_with_data(client, collection_name)

        # 2. Create alias
        self.create_alias(client, collection_name, alias_name)

        # 3. Create snapshot using alias
        self.create_snapshot(client, snapshot_name, alias_name)

        # 4. Describe snapshot via alias should show the real collection name
        info, _ = self.describe_snapshot(client, snapshot_name, alias_name)
        assert info.collection_name == collection_name, (
            f"Expected real collection name '{collection_name}', got '{info.collection_name}'"
        )

        # Cleanup
        self.drop_snapshot(client, snapshot_name, collection_name)
        self.drop_alias(client, alias_name)
        self.drop_collection(client, collection_name)

    @pytest.mark.tags(CaseLabel.L2)
    def test_snapshot_list_via_alias(self):
        """
        target: test listing snapshots using collection alias
        method: create snapshot with real name -> list snapshots via alias
        expected: list returns the same snapshots as using real name
        """
        client = self._client()
        collection_name = cf.gen_collection_name_by_testcase_name()
        alias_name = cf.gen_unique_str(prefix + "_alias")
        snapshot_name = cf.gen_unique_str(prefix)

        # 1. Create collection with data and snapshot
        self._create_collection_with_data(client, collection_name)
        self.create_alias(client, collection_name, alias_name)
        self.create_snapshot(client, snapshot_name, collection_name)

        # 2. List snapshots using alias
        snapshots_via_alias, _ = self.list_snapshots(client, collection_name=alias_name)
        snapshots_via_name, _ = self.list_snapshots(client, collection_name=collection_name)

        assert snapshot_name in snapshots_via_alias, f"Snapshot not found via alias. Got: {snapshots_via_alias}"
        assert snapshots_via_alias == snapshots_via_name, (
            f"Mismatch: via alias={snapshots_via_alias}, via name={snapshots_via_name}"
        )

        # Cleanup
        self.drop_snapshot(client, snapshot_name, collection_name)
        self.drop_alias(client, alias_name)
        self.drop_collection(client, collection_name)

    @pytest.mark.tags(CaseLabel.L2)
    def test_snapshot_restore_from_alias_created_snapshot(self):
        """
        target: test restoring a snapshot that was created via alias
        method: create snapshot via alias -> restore -> verify data
        expected: restore succeeds with full data integrity
        """
        client = self._client()
        collection_name = cf.gen_collection_name_by_testcase_name()
        alias_name = cf.gen_unique_str(prefix + "_alias")
        snapshot_name = cf.gen_unique_str(prefix)
        restored_name = cf.gen_unique_str(prefix + "_restored")

        # 1. Create collection with data and alias
        self._create_collection_with_data(client, collection_name)
        self.create_alias(client, collection_name, alias_name)

        # 2. Create snapshot via alias
        self.create_snapshot(client, snapshot_name, alias_name)

        # 3. Restore snapshot using alias as source (server resolves to real collection)
        job_id, _ = self.restore_snapshot(client, snapshot_name, alias_name, restored_name)
        wait_for_restore_complete(self, client, job_id)

        # 4. Verify restored data
        self.load_collection(client, restored_name)
        res, _ = self.query(client, restored_name, filter="id >= 0", output_fields=["count(*)"])
        assert res[0]["count(*)"] == default_nb

        # Cleanup
        self.drop_snapshot(client, snapshot_name, collection_name)
        self.drop_alias(client, alias_name)
        self.drop_collection(client, collection_name)
        self.drop_collection(client, restored_name)

    @pytest.mark.tags(CaseLabel.L2)
    def test_snapshot_list_restore_jobs_via_alias(self):
        """
        target: test listing restore snapshot jobs using collection alias
        method: restore snapshot to new collection -> create alias on restored
                collection -> list restore jobs via alias
        expected: list_restore_snapshot_jobs returns correct jobs via alias
        """
        client = self._client()
        collection_name = cf.gen_collection_name_by_testcase_name()
        snapshot_name = cf.gen_unique_str(prefix)
        restored_name = cf.gen_unique_str(prefix + "_restored")
        restored_alias = cf.gen_unique_str(prefix + "_restored_alias")

        # 1. Create collection with data and snapshot
        self._create_collection_with_data(client, collection_name)
        self.create_snapshot(client, snapshot_name, collection_name)

        # 2. Restore to new collection
        job_id, _ = self.restore_snapshot(client, snapshot_name, collection_name, restored_name)
        wait_for_restore_complete(self, client, job_id)

        # 3. Create alias on restored collection and list jobs via alias
        self.create_alias(client, restored_name, restored_alias)
        jobs, _ = self.list_restore_snapshot_jobs(client, collection_name=restored_alias)
        job_ids = [j.job_id for j in jobs]
        assert job_id in job_ids, f"Restore job {job_id} not found via alias. Jobs: {job_ids}"

        # Cleanup
        self.drop_snapshot(client, snapshot_name, collection_name)
        self.drop_alias(client, restored_alias)
        self.drop_collection(client, collection_name)
        self.drop_collection(client, restored_name)

    @pytest.mark.tags(CaseLabel.L2)
    def test_snapshot_drop_alias_then_create_snapshot(self):
        """
        target: test that creating snapshot with dropped alias fails
        method: create alias -> drop alias -> create snapshot with dropped alias
        expected: create snapshot with dropped alias fails; real name still works
        """
        client = self._client()
        collection_name = cf.gen_collection_name_by_testcase_name()
        alias_name = cf.gen_unique_str(prefix + "_alias")
        snapshot_name = cf.gen_unique_str(prefix)

        # 1. Create collection with data and alias
        self._create_collection_with_data(client, collection_name)
        self.create_alias(client, collection_name, alias_name)

        # 2. Drop alias
        self.drop_alias(client, alias_name)

        # 3. Create snapshot should fail with dropped alias
        error = {ct.err_code: 100, ct.err_msg: "not found"}
        self.create_snapshot(client, snapshot_name, alias_name, check_task=CheckTasks.err_res, check_items=error)

        # 4. Create snapshot with real name should succeed
        self.create_snapshot(client, snapshot_name, collection_name)

        # Cleanup
        self.drop_snapshot(client, snapshot_name, collection_name)
        self.drop_collection(client, collection_name)

    @pytest.mark.tags(CaseLabel.L2)
    def test_snapshot_alter_alias_then_list_snapshots(self):
        """
        target: test that alias retarget affects snapshot listing
        method: create alias on col_a -> create snapshot on col_a via alias ->
                alter alias to col_b -> list snapshots via alias should show col_b snapshots
        expected: alias retarget correctly affects which collection's snapshots are listed
        """
        client = self._client()
        col_a = cf.gen_collection_name_by_testcase_name() + "_a"
        col_b = cf.gen_collection_name_by_testcase_name() + "_b"
        alias_name = cf.gen_unique_str(prefix + "_alias")
        snapshot_a = cf.gen_unique_str(prefix + "_a")
        snapshot_b = cf.gen_unique_str(prefix + "_b")

        # 1. Create two collections with data
        self._create_collection_with_data(client, col_a)
        self._create_collection_with_data(client, col_b)

        # 2. Create alias pointing to col_a and create snapshot
        self.create_alias(client, col_a, alias_name)
        self.create_snapshot(client, snapshot_a, alias_name)

        # 3. Alter alias to point to col_b and create snapshot
        self.alter_alias(client, col_b, alias_name)
        self.create_snapshot(client, snapshot_b, alias_name)

        # 4. List snapshots via alias should show col_b's snapshots
        snapshots_via_alias, _ = self.list_snapshots(client, collection_name=alias_name)
        assert snapshot_b in snapshots_via_alias, (
            f"Snapshot_b not found via retargeted alias. Got: {snapshots_via_alias}"
        )
        assert snapshot_a not in snapshots_via_alias, (
            f"Snapshot_a should not appear after alias retarget. Got: {snapshots_via_alias}"
        )

        # 5. List directly should show each collection's own snapshots
        snapshots_a, _ = self.list_snapshots(client, collection_name=col_a)
        snapshots_b, _ = self.list_snapshots(client, collection_name=col_b)
        assert snapshot_a in snapshots_a
        assert snapshot_b in snapshots_b

        # Cleanup
        self.drop_snapshot(client, snapshot_a, col_a)
        self.drop_snapshot(client, snapshot_b, col_b)
        self.drop_alias(client, alias_name)
        self.drop_collection(client, col_a)
        self.drop_collection(client, col_b)

    @pytest.mark.tags(CaseLabel.L2)
    def test_restore_target_name_equals_existing_alias_fails(self):
        """
        target: test restoring a snapshot with target_collection_name equal to
                an existing alias should fail (alias and collection share a namespace)
        method: create col_src + snapshot -> create alias A pointing to col_src
                -> restore snapshot to target_collection_name=A
        expected: restore is synchronously rejected with a target-already-exists error;
                  source collection, snapshot, and alias all remain intact
        note: restore admission resolves aliases and rejects an occupied target name
              before creating the target collection
        """
        client = self._client()
        col_src = cf.gen_collection_name_by_testcase_name()
        alias_name = cf.gen_unique_str(prefix + "_alias")
        snapshot_name = cf.gen_unique_str(prefix)

        # 1. Create source collection + snapshot + alias
        self._create_collection_with_data(client, col_src)
        self.create_snapshot(client, snapshot_name, col_src)
        self.create_alias(client, col_src, alias_name)

        # 2. Restore with target_collection_name = existing alias name must fail
        error = {ct.err_code: 1100, ct.err_msg: "already exists in database"}
        res, _ = self.restore_snapshot(
            client,
            snapshot_name,
            col_src,
            alias_name,
            check_task=CheckTasks.err_res,
            check_items=error,
        )
        assert res.code == error[ct.err_code], f"Unexpected restore error: {res}"

        # 3. Verify source, snapshot, and alias are all untouched
        snapshots, _ = self.list_snapshots(client, collection_name=col_src)
        assert snapshot_name in snapshots

        # A restore succeeds with a fresh, non-conflicting target name — proves
        # the alias-conflict was a clean rejection, not a corrupted state.
        clean_target = cf.gen_unique_str(prefix + "_clean")
        job_id, _ = self.restore_snapshot(client, snapshot_name, col_src, clean_target)
        wait_for_restore_complete(self, client, job_id)

        # Cleanup
        self.drop_snapshot(client, snapshot_name, col_src)
        self.drop_alias(client, alias_name)
        self.drop_collection(client, col_src)
        self.drop_collection(client, clean_target)


@pytest.mark.tags(CaseLabel.RBAC)
@pytest.mark.xdist_group(name="snapshot_rbac_serial")
class TestMilvusClientSnapshotRbac(TestMilvusClientSnapshotBase):
    """
    Test RBAC v2 privilege enforcement for snapshot operations.

    Pinned to a single xdist worker via ``xdist_group`` because the
    teardown does a global ``list_users()`` / ``list_roles()`` and drops
    everything non-default. Under ``-n>1`` that cross-deletes objects
    owned by other workers and causes cascading "role not found" /
    "role has privileges" failures (same root cause as #49699).
    """

    user_pre = "snap_user"
    role_pre = "snap_role"

    def setup_method(self, method):
        self._rbac_users = []
        self._rbac_roles = []
        super().setup_method(method)

    def teardown_method(self, method):
        """Clean up users, roles, snapshots and collections created during test."""
        log.info("[snapshot_rbac_teardown] Start teardown ...")
        client = self._client()

        for user in reversed(self._rbac_users):
            if user != ct.default_user:
                self.drop_user(client, user, check_task=CheckTasks.check_nothing)

        # Revoke privileges and drop only roles created by the current test.
        # Must use revoke_privilege_v2 for privileges granted via v2 API,
        # because v2-granted privileges carry db_name="*" which v1 revoke cannot match.
        for role in reversed(self._rbac_roles):
            if role not in ["admin", "public"]:
                res, _ = self.describe_role(client, role, check_task=CheckTasks.check_nothing)
                if isinstance(res, dict) and res.get("privileges"):
                    for privilege in res["privileges"]:
                        self.revoke_privilege_v2(
                            client,
                            role,
                            privilege["privilege"],
                            privilege.get("object_name", "*"),
                            privilege.get("db_name", "*"),
                            check_task=CheckTasks.check_nothing,
                        )
                self.drop_role(client, role, check_task=CheckTasks.check_nothing)

        super().teardown_method(method)

    def _setup_user_with_role(self, root_client, host, port):
        """Helper: create a user + role, assign role, return (user_client, role_name)."""
        user_name = cf.gen_unique_str(self.user_pre)
        role_name = cf.gen_unique_str(self.role_pre)
        password = cf.gen_str_by_length(contain_numbers=True)
        self.create_user(root_client, user_name=user_name, password=password)
        self._rbac_users.append(user_name)
        self.create_role(root_client, role_name=role_name)
        self._rbac_roles.append(role_name)
        self.grant_role(root_client, user_name=user_name, role_name=role_name)

        uri = f"http://{host}:{port}"
        user_client, _ = self.init_milvus_client(uri=uri, user=user_name, password=password)
        return user_client, role_name

    def _prepare_collection_with_snapshot(self, client, nb=500):
        """Helper: create collection, insert data, flush, create snapshot. Return (col_name, snap_name)."""
        collection_name = cf.gen_collection_name_by_testcase_name()
        snapshot_name = cf.gen_unique_str(prefix)
        self.create_collection(client, collection_name, default_dim)
        rng = np.random.default_rng(seed=19530)
        rows = [
            {
                default_primary_key_field_name: i,
                default_vector_field_name: list(rng.random(default_dim)),
            }
            for i in range(nb)
        ]
        self.insert(client, collection_name, rows)
        self.flush(client, collection_name)
        self.create_snapshot(client, snapshot_name, collection_name)
        return collection_name, snapshot_name

    @pytest.mark.tags(CaseLabel.RBAC)
    def test_snapshot_create_denied_without_privilege(self, host, port):
        """
        target: verify CreateSnapshot is denied without privilege
        method: create user with empty role, attempt create_snapshot
        expected: permission denied
        """
        client = self._client()
        collection_name = cf.gen_collection_name_by_testcase_name()
        self.create_collection(client, collection_name, default_dim)

        user_client, role_name = self._setup_user_with_role(client, host, port)

        # should be denied
        snapshot_name = cf.gen_unique_str(prefix)
        self.create_snapshot(user_client, snapshot_name, collection_name, check_task=CheckTasks.check_permission_deny)

    @pytest.mark.tags(CaseLabel.RBAC)
    def test_snapshot_create_allowed_after_grant_v2(self, host, port):
        """
        target: verify CreateSnapshot succeeds after granting privilege via v2 API
        method: grant_privilege_v2 CreateSnapshot to role, then create snapshot
        expected: create snapshot succeeds
        """
        client = self._client()
        collection_name = cf.gen_collection_name_by_testcase_name()
        self.create_collection(client, collection_name, default_dim)
        rng = np.random.default_rng(seed=19530)
        rows = [
            {
                default_primary_key_field_name: i,
                default_vector_field_name: list(rng.random(default_dim)),
            }
            for i in range(500)
        ]
        self.insert(client, collection_name, rows)
        self.flush(client, collection_name)

        user_client, role_name = self._setup_user_with_role(client, host, port)

        # grant Collection-level CreateSnapshot via v2 API (snapshot privileges
        # moved from Global to Collection level in PR #48143)
        self.grant_privilege_v2(client, role_name, "CreateSnapshot", "*", "*")
        time.sleep(10)

        # should succeed
        snapshot_name = cf.gen_unique_str(prefix)
        self.create_snapshot(user_client, snapshot_name, collection_name)

        # cleanup
        self.drop_snapshot(client, snapshot_name, collection_name)

    @pytest.mark.tags(CaseLabel.RBAC)
    def test_snapshot_drop_denied_without_privilege(self, host, port):
        """
        target: verify DropSnapshot is denied without privilege
        method: create snapshot as root, attempt drop as unprivileged user
        expected: permission denied
        """
        client = self._client()
        collection_name, snapshot_name = self._prepare_collection_with_snapshot(client)

        user_client, role_name = self._setup_user_with_role(client, host, port)

        # should be denied
        self.drop_snapshot(user_client, snapshot_name, collection_name, check_task=CheckTasks.check_permission_deny)

        # cleanup
        self.drop_snapshot(client, snapshot_name, collection_name)

    @pytest.mark.tags(CaseLabel.RBAC)
    def test_snapshot_drop_allowed_after_grant_v2(self, host, port):
        """
        target: verify DropSnapshot succeeds after granting privilege via v2 API
        method: grant_privilege_v2 DropSnapshot to role, then drop snapshot
        expected: drop snapshot succeeds
        """
        client = self._client()
        collection_name, snapshot_name = self._prepare_collection_with_snapshot(client)

        user_client, role_name = self._setup_user_with_role(client, host, port)

        # grant via v2 API
        self.grant_privilege_v2(client, role_name, "DropSnapshot", "*", "*")
        time.sleep(10)

        # should succeed
        self.drop_snapshot(user_client, snapshot_name, collection_name)

    @pytest.mark.tags(CaseLabel.RBAC)
    def test_snapshot_list_denied_without_privilege(self, host, port):
        """
        target: verify ListSnapshots is denied without privilege
        method: create snapshot as root, attempt list as unprivileged user
        expected: permission denied
        """
        client = self._client()
        collection_name, snapshot_name = self._prepare_collection_with_snapshot(client)

        user_client, role_name = self._setup_user_with_role(client, host, port)

        # should be denied
        self.list_snapshots(user_client, collection_name=collection_name, check_task=CheckTasks.check_permission_deny)

        # cleanup
        self.drop_snapshot(client, snapshot_name, collection_name)

    @pytest.mark.tags(CaseLabel.RBAC)
    def test_snapshot_list_allowed_after_grant_v2(self, host, port):
        """
        target: verify ListSnapshots succeeds after granting privilege via v2 API
        method: grant_privilege_v2 ListSnapshots to role, then list snapshots
        expected: list snapshots succeeds and returns the snapshot
        """
        client = self._client()
        collection_name, snapshot_name = self._prepare_collection_with_snapshot(client)

        user_client, role_name = self._setup_user_with_role(client, host, port)

        # grant via v2 API
        self.grant_privilege_v2(client, role_name, "ListSnapshots", "*", "*")
        time.sleep(10)

        # should succeed
        snapshots, _ = self.list_snapshots(user_client, collection_name=collection_name)
        assert snapshot_name in snapshots

        # cleanup
        self.drop_snapshot(client, snapshot_name, collection_name)

    @pytest.mark.tags(CaseLabel.RBAC)
    def test_snapshot_describe_denied_without_privilege(self, host, port):
        """
        target: verify DescribeSnapshot is denied without privilege
        method: create snapshot as root, attempt describe as unprivileged user
        expected: permission denied
        """
        client = self._client()
        collection_name, snapshot_name = self._prepare_collection_with_snapshot(client)

        user_client, role_name = self._setup_user_with_role(client, host, port)

        # should be denied
        self.describe_snapshot(user_client, snapshot_name, collection_name, check_task=CheckTasks.check_permission_deny)

        # cleanup
        self.drop_snapshot(client, snapshot_name, collection_name)

    @pytest.mark.tags(CaseLabel.RBAC)
    def test_snapshot_describe_allowed_after_grant_v2(self, host, port):
        """
        target: verify DescribeSnapshot succeeds after granting privilege via v2 API
        method: grant_privilege_v2 DescribeSnapshot to role, then describe snapshot
        expected: describe snapshot succeeds with correct info
        """
        client = self._client()
        collection_name, snapshot_name = self._prepare_collection_with_snapshot(client)

        user_client, role_name = self._setup_user_with_role(client, host, port)

        # grant via v2 API
        self.grant_privilege_v2(client, role_name, "DescribeSnapshot", "*", "*")
        time.sleep(10)

        # should succeed
        info, _ = self.describe_snapshot(user_client, snapshot_name, collection_name)
        assert info.name == snapshot_name

        # cleanup
        self.drop_snapshot(client, snapshot_name, collection_name)

    @pytest.mark.tags(CaseLabel.RBAC)
    def test_snapshot_restore_denied_without_privilege(self, host, port):
        """
        target: verify RestoreSnapshot is denied without privilege
        method: create snapshot as root, attempt restore as unprivileged user
        expected: permission denied
        """
        client = self._client()
        collection_name, snapshot_name = self._prepare_collection_with_snapshot(client)

        user_client, role_name = self._setup_user_with_role(client, host, port)

        # should be denied
        restored_name = cf.gen_unique_str(prefix + "_restored")
        self.restore_snapshot(
            user_client,
            snapshot_name,
            collection_name,
            restored_name,
            check_task=CheckTasks.check_permission_deny,
        )

        # cleanup
        self.drop_snapshot(client, snapshot_name, collection_name)

    @pytest.mark.tags(CaseLabel.RBAC)
    def test_snapshot_restore_allowed_after_grant_v2(self, host, port):
        """
        target: verify RestoreSnapshot succeeds after granting privilege via v2 API
        method: grant_privilege_v2 RestoreSnapshot to role, then restore snapshot
        expected: restore snapshot succeeds
        """
        client = self._client()
        collection_name, snapshot_name = self._prepare_collection_with_snapshot(client)

        user_client, role_name = self._setup_user_with_role(client, host, port)

        # grant via v2 API
        self.grant_privilege_v2(client, role_name, "RestoreSnapshot", "*", "*")
        time.sleep(10)

        # should succeed
        restored_name = cf.gen_unique_str(prefix + "_restored")
        job_id, _ = self.restore_snapshot(user_client, snapshot_name, collection_name, restored_name)
        wait_for_restore_complete(self, client, job_id)

        # cleanup
        self.drop_snapshot(client, snapshot_name, collection_name)
        self.drop_collection(client, restored_name)

    @pytest.mark.tags(CaseLabel.RBAC)
    def test_snapshot_revoke_privilege_v2_then_denied(self, host, port):
        """
        target: verify operation is denied after revoking privilege via v2 API
        method: grant_privilege_v2 CreateSnapshot -> verify allowed -> revoke_privilege_v2 -> verify denied
        expected: permission denied after revocation
        """
        client = self._client()
        collection_name = cf.gen_collection_name_by_testcase_name()
        self.create_collection(client, collection_name, default_dim)
        rng = np.random.default_rng(seed=19530)
        rows = [
            {
                default_primary_key_field_name: i,
                default_vector_field_name: list(rng.random(default_dim)),
            }
            for i in range(500)
        ]
        self.insert(client, collection_name, rows)
        self.flush(client, collection_name)

        user_client, role_name = self._setup_user_with_role(client, host, port)

        # grant via v2 and verify allowed
        self.grant_privilege_v2(client, role_name, "CreateSnapshot", "*", "*")
        time.sleep(10)
        snapshot_name = cf.gen_unique_str(prefix)
        self.create_snapshot(user_client, snapshot_name, collection_name)
        self.drop_snapshot(client, snapshot_name, collection_name)

        # revoke via v2 and verify denied
        self.revoke_privilege_v2(client, role_name, "CreateSnapshot", "*", "*")
        time.sleep(10)
        snapshot_name2 = cf.gen_unique_str(prefix)
        self.create_snapshot(user_client, snapshot_name2, collection_name, check_task=CheckTasks.check_permission_deny)

    @pytest.mark.tags(CaseLabel.RBAC)
    def test_snapshot_v2_privilege_group_collection_readonly(self, host, port):
        """
        target: verify CollectionReadOnly v2 privilege group grants read snapshot ops
        method: grant CollectionReadOnly, attempt describe and list
        expected: describe/list succeed, create/drop/restore denied
        note: snapshot privileges moved from Global (ClusterXxx) to Collection
              level groups in PR #48143 (fixes #47855)
        """
        client = self._client()
        collection_name, snapshot_name = self._prepare_collection_with_snapshot(client)

        user_client, role_name = self._setup_user_with_role(client, host, port)

        # grant CollectionReadOnly (includes DescribeSnapshot + ListSnapshots)
        self.grant_privilege_v2(client, role_name, "CollectionReadOnly", "*", "*")
        time.sleep(10)

        # read ops should succeed
        snapshots, _ = self.list_snapshots(user_client, collection_name=collection_name)
        assert snapshot_name in snapshots

        info, _ = self.describe_snapshot(user_client, snapshot_name, collection_name)
        assert info.name == snapshot_name

        # write ops should be denied
        new_snap = cf.gen_unique_str(prefix)
        self.create_snapshot(user_client, new_snap, collection_name, check_task=CheckTasks.check_permission_deny)
        self.drop_snapshot(user_client, snapshot_name, collection_name, check_task=CheckTasks.check_permission_deny)
        restored_name = cf.gen_unique_str(prefix + "_restored")
        self.restore_snapshot(
            user_client,
            snapshot_name,
            collection_name,
            restored_name,
            check_task=CheckTasks.check_permission_deny,
        )

        # cleanup
        self.drop_snapshot(client, snapshot_name, collection_name)

    @pytest.mark.tags(CaseLabel.RBAC)
    def test_snapshot_v2_privilege_group_collection_readwrite(self, host, port):
        """
        target: verify CollectionReadWrite v2 privilege group grants CRUD snapshot ops
        method: grant CollectionReadWrite, attempt create/drop/describe/list
        expected: create/drop/describe/list succeed, restore denied
        note: CollectionReadWrite = CollectionReadOnly + {CreateSnapshot, DropSnapshot}.
              RestoreSnapshot is only granted by CollectionAdmin.
        """
        client = self._client()
        collection_name = cf.gen_collection_name_by_testcase_name()
        self.create_collection(client, collection_name, default_dim)
        rng = np.random.default_rng(seed=19530)
        rows = [
            {
                default_primary_key_field_name: i,
                default_vector_field_name: list(rng.random(default_dim)),
            }
            for i in range(500)
        ]
        self.insert(client, collection_name, rows)
        self.flush(client, collection_name)

        user_client, role_name = self._setup_user_with_role(client, host, port)

        # grant CollectionReadWrite (adds CreateSnapshot/DropSnapshot)
        self.grant_privilege_v2(client, role_name, "CollectionReadWrite", "*", "*")
        time.sleep(10)

        # create/list/describe/drop should succeed
        snapshot_name = cf.gen_unique_str(prefix)
        self.create_snapshot(user_client, snapshot_name, collection_name)

        snapshots, _ = self.list_snapshots(user_client, collection_name=collection_name)
        assert snapshot_name in snapshots

        info, _ = self.describe_snapshot(user_client, snapshot_name, collection_name)
        assert info.name == snapshot_name

        # restore should still be denied (not in ReadWrite group)
        restored_name = cf.gen_unique_str(prefix + "_restored")
        self.restore_snapshot(
            user_client,
            snapshot_name,
            collection_name,
            restored_name,
            check_task=CheckTasks.check_permission_deny,
        )

        # drop should succeed
        self.drop_snapshot(user_client, snapshot_name, collection_name)

    @pytest.mark.tags(CaseLabel.RBAC)
    def test_snapshot_v2_privilege_group_collection_admin(self, host, port):
        """
        target: verify CollectionAdmin v2 privilege group grants all snapshot ops
        method: grant CollectionAdmin, attempt all snapshot ops
        expected: all snapshot ops succeed
        note: CollectionAdmin = CollectionReadWrite + {RestoreSnapshot, ...}.
        """
        client = self._client()
        collection_name, snapshot_name = self._prepare_collection_with_snapshot(client)

        user_client, role_name = self._setup_user_with_role(client, host, port)

        # grant CollectionAdmin - the highest collection-level privilege group
        self.grant_privilege_v2(client, role_name, "CollectionAdmin", "*", "*")
        time.sleep(10)

        # all snapshot ops should succeed
        new_snap = cf.gen_unique_str(prefix)
        self.create_snapshot(user_client, new_snap, collection_name)

        snapshots, _ = self.list_snapshots(user_client, collection_name=collection_name)
        assert new_snap in snapshots

        info, _ = self.describe_snapshot(user_client, new_snap, collection_name)
        assert info.name == new_snap

        restored_name = cf.gen_unique_str(prefix + "_restored")
        job_id, _ = self.restore_snapshot(user_client, new_snap, collection_name, restored_name)
        wait_for_restore_complete(self, client, job_id)

        self.drop_snapshot(user_client, new_snap, collection_name)

        # cleanup
        self.drop_snapshot(client, snapshot_name, collection_name)
        self.drop_collection(client, restored_name)

    @pytest.mark.tags(CaseLabel.RBAC)
    def test_snapshot_admin_role_has_full_access(self, host, port):
        """
        target: verify built-in admin role has full snapshot access
        method: create user, assign admin role, test all snapshot ops
        expected: all operations succeed
        """
        client = self._client()
        collection_name = cf.gen_collection_name_by_testcase_name()
        self.create_collection(client, collection_name, default_dim)
        rng = np.random.default_rng(seed=19530)
        rows = [
            {
                default_primary_key_field_name: i,
                default_vector_field_name: list(rng.random(default_dim)),
            }
            for i in range(500)
        ]
        self.insert(client, collection_name, rows)
        self.flush(client, collection_name)

        # create user with admin role
        user_name = cf.gen_unique_str(self.user_pre)
        password = cf.gen_str_by_length(contain_numbers=True)
        self.create_user(client, user_name=user_name, password=password)
        self._rbac_users.append(user_name)
        self.grant_role(client, user_name=user_name, role_name="admin")

        uri = f"http://{host}:{port}"
        admin_client, _ = self.init_milvus_client(uri=uri, user=user_name, password=password)

        # all ops should succeed
        snapshot_name = cf.gen_unique_str(prefix)
        self.create_snapshot(admin_client, snapshot_name, collection_name)

        snapshots, _ = self.list_snapshots(admin_client, collection_name=collection_name)
        assert snapshot_name in snapshots

        info, _ = self.describe_snapshot(admin_client, snapshot_name, collection_name)
        assert info.name == snapshot_name

        restored_name = cf.gen_unique_str(prefix + "_restored")
        job_id, _ = self.restore_snapshot(admin_client, snapshot_name, collection_name, restored_name)
        wait_for_restore_complete(self, client, job_id)

        self.drop_snapshot(admin_client, snapshot_name, collection_name)
        self.drop_collection(client, restored_name)

    @pytest.mark.tags(CaseLabel.RBAC)
    def test_snapshot_multiple_privileges_granular_v2(self, host, port):
        """
        target: verify granular privilege combination works correctly via v2 API
        method: grant only ListSnapshots + DescribeSnapshot via v2, verify create/drop/restore denied
        expected: only granted ops succeed, others denied
        """
        client = self._client()
        collection_name, snapshot_name = self._prepare_collection_with_snapshot(client)

        user_client, role_name = self._setup_user_with_role(client, host, port)

        # grant only read-related privileges via v2 API
        self.grant_privilege_v2(client, role_name, "ListSnapshots", "*", "*")
        self.grant_privilege_v2(client, role_name, "DescribeSnapshot", "*", "*")
        time.sleep(10)

        # read ops should succeed
        snapshots, _ = self.list_snapshots(user_client, collection_name=collection_name)
        assert snapshot_name in snapshots

        info, _ = self.describe_snapshot(user_client, snapshot_name, collection_name)
        assert info.name == snapshot_name

        # write ops should be denied
        new_snap = cf.gen_unique_str(prefix)
        self.create_snapshot(user_client, new_snap, collection_name, check_task=CheckTasks.check_permission_deny)
        self.drop_snapshot(user_client, snapshot_name, collection_name, check_task=CheckTasks.check_permission_deny)
        restored_name = cf.gen_unique_str(prefix + "_restored")
        self.restore_snapshot(
            user_client,
            snapshot_name,
            collection_name,
            restored_name,
            check_task=CheckTasks.check_permission_deny,
        )

        # cleanup
        self.drop_snapshot(client, snapshot_name, collection_name)

    @pytest.mark.tags(CaseLabel.RBAC)
    def test_snapshot_public_role_has_no_access(self, host, port):
        """
        target: verify public role has no snapshot privileges by default
        method: create user with only public role, attempt all snapshot ops
        expected: all operations denied
        """
        client = self._client()
        collection_name, snapshot_name = self._prepare_collection_with_snapshot(client)

        # create user without any custom role (only default public role)
        user_name = cf.gen_unique_str(self.user_pre)
        password = cf.gen_str_by_length(contain_numbers=True)
        self.create_user(client, user_name=user_name, password=password)
        self._rbac_users.append(user_name)

        uri = f"http://{host}:{port}"
        user_client, _ = self.init_milvus_client(uri=uri, user=user_name, password=password)

        # all ops should be denied
        new_snap = cf.gen_unique_str(prefix)
        self.create_snapshot(user_client, new_snap, collection_name, check_task=CheckTasks.check_permission_deny)
        self.list_snapshots(user_client, collection_name=collection_name, check_task=CheckTasks.check_permission_deny)
        self.describe_snapshot(user_client, snapshot_name, collection_name, check_task=CheckTasks.check_permission_deny)
        self.drop_snapshot(user_client, snapshot_name, collection_name, check_task=CheckTasks.check_permission_deny)
        restored_name = cf.gen_unique_str(prefix + "_restored")
        self.restore_snapshot(
            user_client,
            snapshot_name,
            collection_name,
            restored_name,
            check_task=CheckTasks.check_permission_deny,
        )

        # cleanup
        self.drop_snapshot(client, snapshot_name, collection_name)

    @pytest.mark.tags(CaseLabel.RBAC)
    def test_snapshot_pin_denied_without_privilege(self, host, port):
        """
        target: verify PinSnapshotData is denied without the privilege
        method: create snapshot as root; attempt pin as unprivileged user
        expected: permission denied
        """
        client = self._client()
        collection_name, snapshot_name = self._prepare_collection_with_snapshot(client)

        user_client, _ = self._setup_user_with_role(client, host, port)

        self.pin_snapshot_data(user_client, snapshot_name, collection_name, check_task=CheckTasks.check_permission_deny)

        # cleanup
        self.drop_snapshot(client, snapshot_name, collection_name)

    @pytest.mark.tags(CaseLabel.RBAC)
    def test_snapshot_pin_allowed_after_grant_v2(self, host, port):
        """
        target: verify PinSnapshotData succeeds after granting the privilege via v2 API
        method: grant PinSnapshotData to role; attempt pin; immediately unpin as root
        expected: pin succeeds with a non-zero pin_id
        note: PinSnapshotData is a Global-level privilege
              (pkg/util/constant.go:122-124)
        """
        client = self._client()
        collection_name, snapshot_name = self._prepare_collection_with_snapshot(client)

        user_client, role_name = self._setup_user_with_role(client, host, port)

        self.grant_privilege_v2(client, role_name, "PinSnapshotData", "*", "*")
        time.sleep(10)

        pin_id, _ = self.pin_snapshot_data(user_client, snapshot_name, collection_name, ttl_seconds=60)
        assert isinstance(pin_id, int) and pin_id > 0, (
            f"pin_snapshot_data should return a positive int pin_id, got {pin_id!r}"
        )

        # Clean up with root (unpin doesn't need user privilege here)
        self.unpin_snapshot_data(client, pin_id, check_task=CheckTasks.check_nothing)

        self.drop_snapshot(client, snapshot_name, collection_name)

    @pytest.mark.tags(CaseLabel.RBAC)
    def test_snapshot_unpin_denied_without_privilege(self, host, port):
        """
        target: verify UnpinSnapshotData is denied without the privilege
        method: unprivileged user attempts unpin with an arbitrary pin_id
        expected: permission denied (privilege check happens before pin lookup)
        """
        client = self._client()
        collection_name, snapshot_name = self._prepare_collection_with_snapshot(client)

        user_client, _ = self._setup_user_with_role(client, host, port)

        # Use an arbitrary pin_id — server must reject on privilege, not on lookup
        self.unpin_snapshot_data(user_client, pin_id=123456789, check_task=CheckTasks.check_permission_deny)

        # cleanup
        self.drop_snapshot(client, snapshot_name, collection_name)

    @pytest.mark.tags(CaseLabel.RBAC)
    def test_restore_revoke_privilege_v2_then_denied(self, host, port):
        """
        target: verify restore is denied after revoking RestoreSnapshot via v2 API
        method: grant -> verify restore succeeds -> revoke -> verify restore denied
        expected: permission denied after revocation
        """
        client = self._client()
        collection_name, snapshot_name = self._prepare_collection_with_snapshot(client)

        user_client, role_name = self._setup_user_with_role(client, host, port)

        # grant and verify allowed
        self.grant_privilege_v2(client, role_name, "RestoreSnapshot", "*", "*")
        time.sleep(10)
        restored_ok = cf.gen_unique_str(prefix + "_ok")
        job_id, _ = self.restore_snapshot(user_client, snapshot_name, collection_name, restored_ok)
        wait_for_restore_complete(self, client, job_id)

        # revoke and verify denied
        self.revoke_privilege_v2(client, role_name, "RestoreSnapshot", "*", "*")
        time.sleep(10)
        restored_denied = cf.gen_unique_str(prefix + "_denied")
        self.restore_snapshot(
            user_client,
            snapshot_name,
            collection_name,
            restored_denied,
            check_task=CheckTasks.check_permission_deny,
        )

        # cleanup
        self.drop_snapshot(client, snapshot_name, collection_name)
        self.drop_collection(client, restored_ok)


class TestMilvusClientSnapshotCreateParams(TestMilvusClientSnapshotBase):
    """Test create_snapshot parameter handling beyond basic lifecycle.

    Focus on the ``compaction_protection_seconds`` option introduced with
    the snapshot feature (see ``internal/proxy/task_snapshot.go:118-126``).
    """

    @pytest.mark.tags(CaseLabel.L1)
    def test_create_snapshot_with_compaction_protection_seconds(self):
        """
        target: test create_snapshot accepts a positive compaction_protection_seconds
        method: create snapshot with compaction_protection_seconds=3600
        expected: snapshot is created and subsequent describe/list succeed
        """
        client = self._client()
        collection_name = cf.gen_collection_name_by_testcase_name()
        snapshot_name = cf.gen_unique_str(prefix)

        self.create_collection(client, collection_name, default_dim)
        rng = np.random.default_rng(seed=19530)
        rows = [
            {
                default_primary_key_field_name: i,
                default_vector_field_name: list(rng.random(default_dim)),
            }
            for i in range(500)
        ]
        self.insert(client, collection_name, rows)
        self.flush(client, collection_name)

        # Call the SDK directly to validate compaction_protection_seconds.
        self.create_snapshot(client, snapshot_name, collection_name, compaction_protection_seconds=3600)

        info, _ = self.describe_snapshot(client, snapshot_name, collection_name)
        assert info.name == snapshot_name

        # Cleanup
        self.drop_snapshot(client, snapshot_name, collection_name)

    @pytest.mark.tags(CaseLabel.L1)
    def test_create_snapshot_compaction_protection_negative(self):
        """
        target: test create_snapshot rejects negative compaction_protection_seconds
        method: pass compaction_protection_seconds=-1
        expected: server raises ParameterInvalid with "non-negative" in message
        """
        client = self._client()
        collection_name = cf.gen_collection_name_by_testcase_name()
        snapshot_name = cf.gen_unique_str(prefix)

        self.create_collection(client, collection_name, default_dim)

        error = {ct.err_code: 1, ct.err_msg: "compaction_protection_seconds"}
        self.create_snapshot(
            client,
            snapshot_name,
            collection_name,
            compaction_protection_seconds=-1,
            check_task=CheckTasks.err_res,
            check_items=error,
        )

    @pytest.mark.tags(CaseLabel.L1)
    def test_create_snapshot_compaction_protection_exceeds_max(self):
        """
        target: test create_snapshot rejects compaction_protection_seconds > server max
        method: pass compaction_protection_seconds well above the default 604800s cap
        expected: server raises ParameterInvalid with "must not exceed" in message
        note: default max is 604800s (7 days) per dataCoord.snapshot.maxCompactionProtectionSeconds
        """
        client = self._client()
        collection_name = cf.gen_collection_name_by_testcase_name()
        snapshot_name = cf.gen_unique_str(prefix)

        self.create_collection(client, collection_name, default_dim)

        error = {ct.err_code: 1, ct.err_msg: "compaction_protection_seconds"}
        self.create_snapshot(
            client,
            snapshot_name,
            collection_name,
            compaction_protection_seconds=999_999_999,
            check_task=CheckTasks.err_res,
            check_items=error,
        )


class TestMilvusClientSnapshotRestoreParams(TestMilvusClientSnapshotBase):
    """Test restore_snapshot parameter handling (cross-db source, etc.)."""

    @pytest.mark.tags(CaseLabel.L2)
    def test_restore_snapshot_source_db_name_explicit(self):
        """
        target: test restore_snapshot honors explicit source_db_name
        method: create snapshot in DB X; from default-db context call restore
                with source_db_name=X and target_db_name="default"
        expected: restore completes; target collection is created in default db
                  with identical row count; source remains in DB X untouched
        note: complements the existing cross-db test which only exercises
              target_db_name. This test exercises source_db_name explicitly.
        """
        client = self._client()
        source_db = cf.gen_unique_str("test_src_db")
        collection_name = cf.gen_collection_name_by_testcase_name()
        snapshot_name = cf.gen_unique_str(prefix)
        restored_name = cf.gen_unique_str(prefix + "_restored")

        # 1. Create source db and populate collection + snapshot inside it
        self.create_database(client, source_db)
        source_client = self._client(db_name=source_db)
        self.create_collection(source_client, collection_name, default_dim)
        rng = np.random.default_rng(seed=19530)
        rows = [
            {
                default_primary_key_field_name: i,
                default_vector_field_name: list(rng.random(default_dim)),
            }
            for i in range(default_nb)
        ]
        self.insert(source_client, collection_name, rows)
        self.flush(source_client, collection_name)
        self.create_snapshot(source_client, snapshot_name, collection_name)

        # 2. Restore from default-db client via explicit source_db_name
        job_id, _ = self.restore_snapshot(
            client,
            snapshot_name,
            collection_name,
            restored_name,
            source_db_name=source_db,
            target_db_name="default",
        )
        wait_for_restore_complete(self, client, job_id, timeout=120)

        # 3. Target collection lives in default db
        default_collections, _ = self.list_collections(client)
        assert restored_name in default_collections, (
            f"Restored collection should be in default db, got {default_collections}"
        )

        self.load_collection(client, restored_name)
        res, _ = self.query(client, restored_name, filter="id >= 0", output_fields=["count(*)"])
        assert res[0]["count(*)"] == default_nb, f"Restored collection should have {default_nb} rows"

        # 4. Source still exists in source_db
        source_collections, _ = self.list_collections(source_client)
        assert collection_name in source_collections, f"Source collection missing in {source_db}: {source_collections}"

        # Cleanup
        self.drop_snapshot(source_client, snapshot_name, collection_name)
        self.drop_collection(source_client, collection_name)
        self.drop_collection(client, restored_name)
        self.drop_database(client, source_db)


class TestMilvusClientSnapshotPin(TestMilvusClientSnapshotBase):
    """Test pin_snapshot_data / unpin_snapshot_data.

    These APIs exist in both the SDK (``pymilvus/milvus_client/milvus_client.py``)
    and the server (``internal/proxy/task_snapshot.go:839-1029``) but are not
    exercised by existing tests. They are the admin-facing hooks for holding
    snapshot segments against compaction/GC during out-of-band copy-out.
    """

    def _prepare(self, client, nb=500):
        """Helper: create collection + snapshot, return (collection, snapshot)."""
        collection_name = cf.gen_collection_name_by_testcase_name()
        snapshot_name = cf.gen_unique_str(prefix)
        self.create_collection(client, collection_name, default_dim)
        rng = np.random.default_rng(seed=19530)
        rows = [
            {
                default_primary_key_field_name: i,
                default_vector_field_name: list(rng.random(default_dim)),
            }
            for i in range(nb)
        ]
        self.insert(client, collection_name, rows)
        self.flush(client, collection_name)
        self.create_snapshot(client, snapshot_name, collection_name)
        return collection_name, snapshot_name

    @pytest.mark.tags(CaseLabel.L1)
    def test_pin_snapshot_data_basic(self):
        """
        target: test basic pin → unpin flow
        method: pin with ttl=60; assert pin_id > 0; unpin; drop snapshot still works
        expected: pin returns a positive int pin_id; unpin is side-effect free
        """
        client = self._client()
        collection_name, snapshot_name = self._prepare(client)

        pin_id, _ = self.pin_snapshot_data(client, snapshot_name, collection_name, ttl_seconds=60)
        assert isinstance(pin_id, int) and pin_id > 0, (
            f"pin_snapshot_data should return a positive pin_id, got {pin_id!r}"
        )

        self.unpin_snapshot_data(client, pin_id)

        # Snapshot must still be intact after pin/unpin cycle
        info, _ = self.describe_snapshot(client, snapshot_name, collection_name)
        assert info.name == snapshot_name

        # Cleanup
        self.drop_snapshot(client, snapshot_name, collection_name)

    @pytest.mark.tags(CaseLabel.L2)
    def test_pin_snapshot_blocks_drop(self):
        """
        target: test that a pin blocks drop_snapshot until unpinned
        method: pin with ttl=300s; attempt drop → expect failure; unpin → drop succeeds
        expected: drop fails while pin is active; error mentions pin; drop works after unpin
        note: mirrors the pin-based protection exercised indirectly by
              ``test_snapshot_drop_and_restore_race`` in TestMilvusClientSnapshotLifecycle.
        """
        client = self._client()
        collection_name, snapshot_name = self._prepare(client)

        pin_id, _ = self.pin_snapshot_data(client, snapshot_name, collection_name, ttl_seconds=300)

        # drop should be rejected while pinned
        error = {ct.err_code: 2601, ct.err_msg: "active pins exist"}
        self.drop_snapshot(
            client,
            snapshot_name,
            collection_name,
            timeout=30,
            check_task=CheckTasks.err_res,
            check_items=error,
        )

        # Unpin releases the hold
        self.unpin_snapshot_data(client, pin_id)

        # drop should now succeed
        self.drop_snapshot(client, snapshot_name, collection_name)

        snapshots, _ = self.list_snapshots(client, collection_name=collection_name)
        assert snapshot_name not in snapshots

    @pytest.mark.tags(CaseLabel.L2)
    def test_pin_snapshot_ttl_expiration_allows_drop(self):
        """
        target: verify expired snapshot pins no longer block drop_snapshot while active pins still do
        method: create short-TTL (5s) pin -> verify drop is blocked -> add long-TTL (120s) pin ->
                wait for short TTL to expire -> verify long pin still blocks drop -> unpin only the long pin ->
                verify drop_snapshot succeeds without manually unpinning the expired short pin
        expected: expired pins no longer block drop while active pins still do
        """
        client = self._client()
        collection_name, snapshot_name = self._prepare(client, nb=200)

        long_pin_id = None
        snapshot_dropped = False
        try:
            short_pin_id, _ = self.pin_snapshot_data(client, snapshot_name, collection_name, ttl_seconds=5)
            assert short_pin_id > 0

            # First verify the short-TTL pin blocks drop on its own before adding a long-lived pin.
            error = {ct.err_code: 2601, ct.err_msg: "active pins exist"}
            self.drop_snapshot(
                client,
                snapshot_name,
                collection_name,
                timeout=30,
                check_task=CheckTasks.err_res,
                check_items=error,
            )

            long_pin_id, _ = self.pin_snapshot_data(client, snapshot_name, collection_name, ttl_seconds=120)
            assert long_pin_id > 0 and short_pin_id != long_pin_id

            # Wait for the 5s pin to expire; the 120s pin must still block drop.
            time.sleep(7)
            self.drop_snapshot(
                client,
                snapshot_name,
                collection_name,
                timeout=30,
                check_task=CheckTasks.err_res,
                check_items=error,
            )

            # Unpin only the long-lived pin; drop must succeed because short_pin_id expired.
            self.unpin_snapshot_data(client, long_pin_id)
            long_pin_id = None

            self.drop_snapshot(client, snapshot_name, collection_name)
            snapshot_dropped = True

            snapshots, _ = self.list_snapshots(client, collection_name=collection_name)
            assert snapshot_name not in snapshots
        finally:
            if long_pin_id is not None:
                self.unpin_snapshot_data(client, long_pin_id, check_task=CheckTasks.check_nothing)
            if not snapshot_dropped:
                self.drop_snapshot(client, snapshot_name, collection_name, check_task=CheckTasks.check_nothing)

    @pytest.mark.tags(CaseLabel.L1)
    def test_pin_snapshot_invalid_ttl_negative(self):
        """
        target: test pin rejects negative ttl_seconds
        method: call pin with ttl_seconds=-1
        expected: server returns ParameterInvalid with "non-negative"
        """
        client = self._client()
        collection_name, snapshot_name = self._prepare(client)

        error = {ct.err_code: 1, ct.err_msg: "ttl_seconds"}
        self.pin_snapshot_data(
            client,
            snapshot_name,
            collection_name,
            ttl_seconds=-1,
            check_task=CheckTasks.err_res,
            check_items=error,
        )

        # Cleanup
        self.drop_snapshot(client, snapshot_name, collection_name)

    @pytest.mark.tags(CaseLabel.L1)
    def test_pin_snapshot_invalid_ttl_exceeds_max(self):
        """
        target: test pin rejects ttl_seconds beyond the 30-day cap
        method: call pin with ttl_seconds > 2592000 (30 days)
        expected: server returns ParameterInvalid with "exceeds maximum"
        note: cap defined in internal/proxy/task_snapshot.go:891 (maxPinTTLSeconds)
        """
        client = self._client()
        collection_name, snapshot_name = self._prepare(client)

        error = {ct.err_code: 1, ct.err_msg: "ttl_seconds"}
        self.pin_snapshot_data(
            client,
            snapshot_name,
            collection_name,
            ttl_seconds=2_592_001,
            check_task=CheckTasks.err_res,
            check_items=error,
        )

        # Cleanup
        self.drop_snapshot(client, snapshot_name, collection_name)

    @pytest.mark.tags(CaseLabel.L1)
    def test_pin_nonexistent_snapshot(self):
        """
        target: test pin on a non-existent snapshot fails cleanly
        method: pin a snapshot_name that was never created
        expected: server returns a clear error (typically not found / snapshot metadata missing)
        """
        client = self._client()
        collection_name = cf.gen_collection_name_by_testcase_name()
        self.create_collection(client, collection_name, default_dim)

        error = {ct.err_code: 1, ct.err_msg: "not found"}
        self.pin_snapshot_data(
            client,
            cf.gen_unique_str("ghost"),
            collection_name,
            ttl_seconds=60,
            check_task=CheckTasks.err_res,
            check_items=error,
        )

    @pytest.mark.tags(CaseLabel.L2)
    def test_unpin_invalid_pin_id(self):
        """
        target: test unpin with an unknown / never-issued pin_id
        method: call unpin with a random int not produced by pin_snapshot_data
        expected: server either ignores idempotently or returns a clear error;
                  no hang, no system inconsistency
        """
        client = self._client()

        # Either the call raises a clear error, or it silently no-ops.
        # Both are acceptable — the key is it must not hang or corrupt state.
        res, is_succ = self.unpin_snapshot_data(
            client,
            pin_id=987_654_321,
            timeout=30,
            check_task=CheckTasks.check_nothing,
        )
        if is_succ:
            log.info("unpin with unknown pin_id was idempotent (no error)")
        else:
            log.info(f"unpin with unknown pin_id rejected: {res}")
            assert str(res), "unpin error, if any, must carry a message"
