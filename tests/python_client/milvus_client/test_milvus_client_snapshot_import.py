"""Snapshot Import E2E: smoke, functionality, errors, security and compatibility.

Each test method has one level shared by all its parameterized instances.
PR CI runs L0/L1; the daily regression runs L2.
SI-FN-07, SI-FN-15, SI-FN-24 and SI-FN-25 run in the Agentic Snapshot Import
L3 regression (agentic-milvus-test #351), along with the BM25 variants of SI-FN-14.
"""

import base64
import hashlib
import io
import json
import re
import time
from copy import deepcopy
from urllib.parse import unquote, urlsplit
from uuid import uuid4

import ml_dtypes
import numpy as np
import pytest
import urllib3
from base.client_v2_base import TestMilvusClientV2Base
from common import common_func as cf
from common.common_type import CaseLabel
from common.external_table_common import build_external_spec, get_minio_config, new_minio_client
from common.snapshot_import_common import (
    FUNCTION_CASE_IDS,
    FUNCTION_CASES,
    IndexEvidencePending,
    SnapshotBatchBase,
    _data_key,
    _segment_header,
    _snapshot_read_path,
    assert_external_credentials_rejected,
    assert_external_snapshot_search,
    assert_owned_index_definition,
    assert_owned_index_search,
    assert_owned_reload,
    assert_scalar_rows,
    assert_snapshot_objects_unchanged,
    assert_source_readonly,
    assert_target_snapshot_storage,
    avro_manifest,
    build_legacy_storage_fixture,
    bundle_fingerprints,
    copy_legacy_descriptors,
    export_snapshot,
    external_snapshot_bucket,
    foreign_export_uri,
    function_rows,
    function_spec,
    inspect_snapshot_lob_inventory,
    inspect_snapshot_ownership,
    normalize_output,
    object_bytes,
    owned_bundle_fingerprints,
    ownership_rows,
    ownership_runtime_config,
    plain_rows,
    put_target_bucket_decoys,
    read_referenced_snapshot,
    read_snapshot_inventory,
    read_snapshot_objects,
    read_snapshot_partition_inventory,
    relocate_snapshot_bundle,
    remove_snapshot_export,
    request_snapshot_import,
    scalar_fields,
    scalar_filters,
    scalar_rows,
    snapshot_file_fingerprints,
    snapshot_manifest_versions,
    wait_for_owned_indexes,
    wait_for_snapshot_export,
)
from minio.credentials import StaticProvider
from minio.error import S3Error
from minio.minioadmin import MinioAdmin
from pymilvus import DataType
from pymilvus.bulk_writer import abort_import, commit_import, get_import_progress
from pymilvus.exceptions import MilvusException
from sklearn.utils import murmurhash3_32
from utils.util_log import test_log as log

FIELDS = ["id", "source_uid", "score", "flag", "tag", "vec"]
DIM = 32


class TestMilvusClientSnapshotImportIndependent(TestMilvusClientV2Base):
    """Tests requiring private snapshot producers and Import destinations.

    When to add tests here: snapshot Import cases that modify data or schema.
    Fixture: snapshot_resources owns only this test's client, collections and snapshot.
    """

    skip_global_role_cleanup = True

    def setup_method(self, method):
        super().setup_method(method)
        self.tear_down_collection_names = []
        self.resource_group_list = []

    @pytest.mark.tags(CaseLabel.L0)
    def test_referenced_snapshot_auto_commit(self, snapshot_resources, minio_host, minio_bucket, db_name):
        """
        target: SI-SM-01, automatically import a V3 Referenced snapshot into an existing target
        method: insert 128 source rows and one target sentinel; snapshot; Import; query/search; reload
        expected: Completed without CommitImport; 129 exact rows; unchanged target definitions and source references
        """
        client, source, target, snapshot = snapshot_resources

        # Step 1: Create matching schemas and verify actual FieldIDs.
        self._create_collection(client, source, "src_vec_idx")
        self._create_collection(client, target, "dst_vec_idx")
        source_fields = self.describe_collection(client, source)[0]["fields"]
        target_fields = self.describe_collection(client, target)[0]["fields"]
        assert {f["name"]: f["field_id"] for f in source_fields} == {f["name"]: f["field_id"] for f in target_fields}
        assert {f["name"] for f in source_fields} == set(FIELDS)

        # Step 2: Insert source rows and a target sentinel; freeze the input truth.
        rows = [
            {
                "id": i,
                "source_uid": f"src_{i}",
                "score": i * 10,
                "flag": i % 2 == 0,
                "tag": f"tag_{i}",
                "vec": [(i * DIM + j) / 4096 for j in range(DIM)],
            }
            for i in range(128)
        ]
        sentinel = {
            "id": 10000,
            "source_uid": "target_existing",
            "score": -1,
            "flag": True,
            "tag": "sentinel",
            "vec": [2 + j / 4096 for j in range(DIM)],
        }
        expected = {row["id"]: row for row in deepcopy(rows + [sentinel])}
        self.insert(client, source, rows)
        self.insert(client, target, [deepcopy(sentinel)])
        self.flush(client, source)
        self.flush(client, target)
        self.load_collection(client, target)
        self._assert_rows(client, target, {sentinel["id"]: sentinel})
        definitions_before = self._definitions(client, target)

        # Step 3: Create a Referenced snapshot and verify its source is Storage V3.
        self.create_snapshot(client, snapshot, source, db_name=db_name)
        metadata_uri = self.describe_snapshot(client, snapshot, source, db_name=db_name)[0].s3_location
        store = new_minio_client(get_minio_config(minio_host, minio_bucket))
        metadata, segments, source_objects = read_referenced_snapshot(store, minio_bucket, metadata_uri)
        assert metadata["layout"] in ("SnapshotLayoutReferenced", 1)
        data_segments = [segment for segment in segments if segment["num_of_rows"] > 0]
        assert data_segments and all(segment["storage_version"] == 3 for segment in data_segments)
        assert sum(segment["num_of_rows"] for segment in data_segments) == len(rows)

        # Step 4: Import the original URI with auto_commit=true; do not call CommitImport.
        url = cf.param_info.param_uri or f"http://{cf.param_info.param_host}:{cf.param_info.param_port}"
        response = self._request_snapshot_import(
            url,
            target,
            metadata_uri,
            db_name,
            options={"backup": "true", "source_type": "snapshot", "auto_commit": "true"},
        )
        assert response["code"] == 0, response
        job_id = response["data"]["jobId"]
        assert job_id
        log.info(f"SI-SM-01 Import job_id={job_id}, source={source}, target={target}")

        # Step 5: Wait for a terminal job state and verify automatic completion.
        progress = self._wait_for_import(url, job_id, db_name)
        self._retain_import_resources = False
        assert progress["state"] == "Completed", progress
        assert progress["importedRows"] == len(rows), progress

        # Step 6: Wait for the target index, then verify every row and FLAT/L2 top-k.
        assert self.wait_for_index_ready(client, target, index_name="dst_vec_idx", timeout=120)
        self._assert_rows(client, target, expected)
        self._assert_search(client, target, expected)

        # Step 7: Release/load and repeat the complete data checks.
        self.release_collection(client, target)
        assert self.get_load_state(client, target)[0]["state"].name == "NotLoad"
        self.load_collection(client, target)
        assert self.get_load_state(client, target)[0]["state"].name == "Loaded"
        self._assert_rows(client, target, expected)
        self._assert_search(client, target, expected)

        # Step 8: Import must not replace target definitions or modify snapshot objects.
        assert self._definitions(client, target) == definitions_before
        assert self.describe_snapshot(client, snapshot, source, db_name=db_name)[0].s3_location == metadata_uri
        assert read_snapshot_objects(store, minio_bucket, metadata_uri) == source_objects

    @pytest.mark.tags(CaseLabel.L0)
    def test_self_contained_snapshot_relocated_manual_commit(self, snapshot_resources, snapshot_exports, db_name):
        """
        target: SI-SM-02, import a relocated SelfContained snapshot with explicit commit
        method: export; copy the whole bundle; remove the old copy; Import; check invisibility; Commit; reload
        expected: only the sentinel before Commit; 129 exact rows afterwards; no dependence on the old export prefix
        """
        client, source, target, snapshot = snapshot_resources
        store, bucket, export_a, export_b = snapshot_exports
        url = cf.param_info.param_uri or f"http://{cf.param_info.param_host}:{cf.param_info.param_port}"
        api_key = cf.param_info.param_token

        # Step 1: Prepare the same schema/data as SI-SM-01 and one existing target row.
        self._create_collection(client, source, "src_vec_idx")
        self._create_collection(client, target, "dst_vec_idx")
        source_fields = self.describe_collection(client, source)[0]["fields"]
        target_fields = self.describe_collection(client, target)[0]["fields"]
        assert {f["name"]: f["field_id"] for f in source_fields} == {f["name"]: f["field_id"] for f in target_fields}
        rows = [
            {
                "id": i,
                "source_uid": f"src_{i}",
                "score": i * 10,
                "flag": i % 2 == 0,
                "tag": f"tag_{i}",
                "vec": [(i * DIM + j) / 4096 for j in range(DIM)],
            }
            for i in range(128)
        ]
        sentinel = {
            "id": 10000,
            "source_uid": "target_existing",
            "score": -1,
            "flag": True,
            "tag": "sentinel",
            "vec": [2 + j / 4096 for j in range(DIM)],
        }
        expected = {row["id"]: row for row in deepcopy(rows + [sentinel])}
        self.insert(client, source, rows)
        self.insert(client, target, [deepcopy(sentinel)])
        self.flush(client, source)
        self.flush(client, target)
        self.load_collection(client, target)
        self._assert_rows(client, target, {sentinel["id"]: sentinel})

        # Step 2: Export a snapshot into this test's private export_a.
        self.create_snapshot(client, snapshot, source, db_name=db_name)
        self._retain_import_resources = True
        submit, export_id, self._retain_import_resources = export_snapshot(
            url, source, snapshot, export_a, db_name, api_key
        )
        assert export_id, submit
        exported = wait_for_snapshot_export(url, export_id, db_name, api_key)
        self._retain_import_resources = False
        assert submit["code"] == 0, submit
        assert exported["state"] == "ExportSnapshotCompleted", exported
        assert exported["collectionName"] == source and exported["snapshotName"] == snapshot
        assert int(exported["totalBytes"]) > 0, exported

        # Step 3: Copy all objects unchanged, verify their bytes, then remove only export_a.
        moved_uri = relocate_snapshot_bundle(
            store, bucket, exported["snapshotMetadataURI"], export_a, export_b, expected_rows=len(rows)
        )
        assert not list(store.list_objects(bucket, prefix=export_a, recursive=True))

        # Step 4: Import from export_b and wait for Uncommitted without publishing rows.
        response = self._request_snapshot_import(
            url,
            target,
            moved_uri,
            db_name,
            options={"backup": "true", "source_type": "snapshot", "auto_commit": "false"},
        )
        assert response["code"] == 0, response
        job_id = response["data"]["jobId"]
        assert job_id
        log.info(f"SI-SM-02 Import job_id={job_id}, source={source}, target={target}")
        progress = self._wait_for_import(url, job_id, db_name, expected_state="Uncommitted")
        self._retain_import_resources = progress["state"] not in ("Completed", "Failed")
        assert progress["state"] == "Uncommitted", progress
        assert progress["importedRows"] == len(rows), progress
        self._assert_rows(client, target, {sentinel["id"]: sentinel})

        # Step 5: Explicitly commit the same job, then verify all fields and vector search.
        response = commit_import(url=url, job_id=job_id, db_name=db_name, api_key=api_key, timeout=30).json()
        assert response["code"] == 0, response
        progress = self._wait_for_import(url, job_id, db_name)
        self._retain_import_resources = False
        assert progress["state"] == "Completed", progress
        assert progress["importedRows"] == len(rows), progress
        assert self.wait_for_index_ready(client, target, index_name="dst_vec_idx", timeout=120)
        self._assert_rows(client, target, expected)
        self._assert_search(client, target, expected)

        # Step 6: Release/load and check again while the original export_a remains absent.
        self.release_collection(client, target)
        assert self.get_load_state(client, target)[0]["state"].name == "NotLoad"
        self.load_collection(client, target)
        assert self.get_load_state(client, target)[0]["state"].name == "Loaded"
        self._assert_rows(client, target, expected)
        self._assert_search(client, target, expected)
        assert not list(store.list_objects(bucket, prefix=export_a, recursive=True))

    @pytest.mark.tags(CaseLabel.L1)
    @pytest.mark.parametrize("layout", ["referenced", "self_contained"])
    def test_snapshot_import_uses_captured_content(self, snapshot_pair_resources, layout, db_name, record_property):
        """
        target: SI-FN-01, import each snapshot's captured content after the source changes
        method: capture S1; insert/delete; capture S2; import both into empty targets; compare all fields and reload
        expected: S1 has PK 0..127; S2 has PK 16..143; record manifest-version advancement separately
        """
        client, source, targets, snapshots, store, bucket, export_prefixes = snapshot_pair_resources
        url = cf.param_info.param_uri or f"http://{cf.param_info.param_host}:{cf.param_info.param_port}"
        api_key = cf.param_info.param_token

        # Step 1: Create the two empty targets and freeze both independent oracles.
        target_fields = []
        for target in targets:
            self._create_collection(client, target, "dst_vec_idx", shards_num=1)
            target_fields.append(self.describe_collection(client, target)[0]["fields"])
            self.load_collection(client, target)
            self._assert_rows(client, target, {})
        rows = [
            {
                "id": i,
                "source_uid": f"src_{i}",
                "score": i * 10,
                "flag": i % 2 == 0,
                "tag": f"tag_{i}",
                "vec": [(i * DIM + j) / 4096 for j in range(DIM)],
            }
            for i in range(144)
        ]
        expected_s1 = {row["id"]: row for row in deepcopy(rows[:128])}
        expected_s2 = {row["id"]: row for row in deepcopy(rows[16:])}

        # Steps 2–3: Rebuild S1 and S2 together if L0 was compacted before capture.
        deleted_pks = set(range(16))
        for attempt in range(1, 4):
            self._create_collection(client, source, "src_vec_idx", shards_num=1)
            source_info = self.describe_collection(client, source)[0]
            assert source_info["num_shards"] == 1
            assert all(
                {f["name"]: f["field_id"] for f in source_info["fields"]} == {f["name"]: f["field_id"] for f in fields}
                for fields in target_fields
            )
            assert self.insert(client, source, deepcopy(rows[:128]))[0]["insert_count"] == 128
            self.flush(client, source)
            s1_uri, s1_meta, s1_segments, s1_objects, s1_deleted = self._capture_snapshot_input(
                client, source, snapshots[0], store, bucket, db_name
            )
            assert sum(s["num_of_rows"] for s in s1_segments if s["segment_level"] != 1) == 128
            assert not s1_deleted

            assert self.insert(client, source, deepcopy(rows[128:]))[0]["insert_count"] == 16
            assert self.delete(client, source, ids=sorted(deleted_pks))[0]["delete_count"] == len(deleted_pks)
            s2_uri, s2_meta, s2_segments, s2_objects, s2_deleted = self._capture_snapshot_input(
                client, source, snapshots[1], store, bucket, db_name
            )
            s2_rows = sum(s["num_of_rows"] for s in s2_segments if s["segment_level"] != 1)
            assert s2_rows <= 144 and s2_deleted <= deleted_pks, (s2_rows, s2_deleted)
            evidence = (
                f"SI-FN-01 L0 fixture attempt={attempt}, source_id={source_info['collection_id']}, "
                f"S2 rows={s2_rows}/144, deletes={sorted(s2_deleted)}"
            )
            if s2_rows == 144 and s2_deleted == deleted_pks:
                log.info(f"{evidence}, captured")
                break
            log.warning(f"{evidence}, incomplete; rebuilding S1 and S2")
            self._discard_l0_source(client, source, snapshots, db_name)
        else:
            pytest.fail(f"{evidence}. L0 fixture preparation failed; Import was not submitted")
        self.load_collection(client, source)
        self._assert_rows(client, source, expected_s2)
        assert_snapshot_objects_unchanged(store, bucket, s1_objects)

        # Step 4: Record whether the same source segment actually advanced its manifest version.
        versions_s1, versions_s2 = snapshot_manifest_versions(s1_meta), snapshot_manifest_versions(s2_meta)
        advanced = [
            segment_id
            for segment_id in versions_s1.keys() & versions_s2.keys()
            if versions_s1[segment_id][0] == versions_s2[segment_id][0]
            and versions_s2[segment_id][1] > versions_s1[segment_id][1]
        ]
        record_property("snapshot_layout", layout)
        record_property("same_segment_manifest_version_advance", "Observed" if advanced else "NotCovered")
        log.info(f"SI-FN-01 manifest versions: S1={versions_s1}, S2={versions_s2}")
        if not advanced:
            log.warning("SI-FN-01: manifest-version advancement not observed; only content isolation is exercised")

        # Step 5: For SelfContained, export both fixed snapshots AFTER the source changed.
        input_uris = [s1_uri, s2_uri]
        captured_objects = [s1_objects, s2_objects]
        if layout == "self_contained":
            for index, snapshot in enumerate(snapshots):
                self._retain_import_resources = True
                submit, export_id, self._retain_import_resources = export_snapshot(
                    url, source, snapshot, export_prefixes[index], db_name, api_key
                )
                assert export_id, submit
                exported = wait_for_snapshot_export(url, export_id, db_name, api_key)
                self._retain_import_resources = False
                assert submit["code"] == 0, submit
                assert exported["state"] == "ExportSnapshotCompleted", exported
                assert exported["collectionName"] == source and exported["snapshotName"] == snapshot
                input_uris[index] = exported["snapshotMetadataURI"]
                _, segments, objects, deleted = read_snapshot_inventory(store, bucket, input_uris[index], layout)
                assert sum(s["num_of_rows"] for s in segments if s["segment_level"] != 1) == (128, 144)[index]
                assert deleted == (set(), set(range(16)))[index]
                captured_objects.append(objects)

        # Step 6: Import S1 and S2 separately, then compare exact rows before and after reload.
        for target, metadata_uri, expected in zip(targets, input_uris, (expected_s1, expected_s2)):
            response = self._request_snapshot_import(
                url,
                target,
                metadata_uri,
                db_name,
                options={"backup": "true", "source_type": "snapshot", "auto_commit": "true"},
            )
            assert response["code"] == 0, response
            job_id = response["data"]["jobId"]
            assert job_id
            log.info(f"SI-FN-01 layout={layout}, target={target}, job_id={job_id}")
            progress = self._wait_for_import(url, job_id, db_name)
            self._retain_import_resources = False
            assert progress["state"] == "Completed", progress
            assert progress["importedRows"] == len(expected), progress
            assert self.wait_for_index_ready(client, target, index_name="dst_vec_idx", timeout=120)
            self._assert_rows(client, target, expected)
            self.release_collection(client, target)
            assert self.get_load_state(client, target)[0]["state"].name == "NotLoad"
            self.load_collection(client, target)
            assert self.get_load_state(client, target)[0]["state"].name == "Loaded"
            self._assert_rows(client, target, expected)
        for objects in captured_objects:
            assert_snapshot_objects_unchanged(store, bucket, objects)

    @pytest.mark.tags(CaseLabel.L1)
    @pytest.mark.parametrize("layout", ["referenced", "self_contained"])
    @pytest.mark.parametrize(
        "pk_type", [pytest.param(DataType.INT64, id="int64"), pytest.param(DataType.VARCHAR, id="varchar")]
    )
    def test_snapshot_import_applies_l0_deletes(self, snapshot_l0_resources, layout, pk_type, db_name):
        """
        target: SI-FN-02, apply captured L0 deletes for Int64/VarChar PKs in both snapshot layouts
        method: insert 128; delete 32; require real applicable L0; import; compare all rows and reload
        expected: exactly the remaining 96 rows, deleted PKs absent; missing L0 is not a pass
        """
        client, source, target, snapshot, store, bucket, export_prefix = snapshot_l0_resources
        url = cf.param_info.param_uri or f"http://{cf.param_info.param_host}:{cf.param_info.param_port}"
        api_key = cf.param_info.param_token

        # Step 1: Create matching schemas and freeze the input truth before any API call mutates it.
        self._create_collection(client, target, "dst_vec_idx", pk_type=pk_type, shards_num=1)
        self.load_collection(client, target)
        self._assert_rows(client, target, {}, filter_expr="")
        rows = [
            {
                "id": i if pk_type == DataType.INT64 else f"pk_{i:03d}",
                "source_uid": f"src_{i}",
                "score": i * 10,
                "flag": i % 2 == 0,
                "tag": f"tag_{i}",
                "vec": [(i * DIM + j) / 4096 for j in range(DIM)],
            }
            for i in range(128)
        ]
        deleted_pks = {row["id"] for row in rows[:32]}
        expected = {row["id"]: row for row in deepcopy(rows[32:])}

        # Step 2: Require 128 captured raw rows plus the 32 actual applicable L0 deletes.
        metadata_uri, source_objects = self._capture_snapshot_with_l0(
            client,
            source,
            target,
            snapshot,
            store,
            bucket,
            db_name,
            rows,
            deleted_pks,
            pk_type=pk_type,
            case_id="SI-FN-02",
        )

        # Step 3: SelfContained must preserve the same data and L0 inventory in the exported bundle.
        captured_objects = [source_objects]
        if layout == "self_contained":
            self._retain_import_resources = True
            submit, export_id, self._retain_import_resources = export_snapshot(
                url, source, snapshot, export_prefix, db_name, api_key
            )
            assert export_id, submit
            exported = wait_for_snapshot_export(url, export_id, db_name, api_key)
            self._retain_import_resources = False
            assert submit["code"] == 0, submit
            assert exported["state"] == "ExportSnapshotCompleted", exported
            assert exported["collectionName"] == source and exported["snapshotName"] == snapshot
            metadata_uri = exported["snapshotMetadataURI"]
            _, segments, objects, deleted = read_snapshot_inventory(store, bucket, metadata_uri, layout, pk_type)
            assert sum(s["num_of_rows"] for s in segments if s["segment_level"] != 1) == len(rows)
            assert deleted == deleted_pks
            captured_objects.append(objects)

        # Step 4: Automatically commit one Import into the empty target.
        response = self._request_snapshot_import(
            url,
            target,
            metadata_uri,
            db_name,
            options={"backup": "true", "source_type": "snapshot", "auto_commit": "true"},
        )
        assert response["code"] == 0, response
        job_id = response["data"]["jobId"]
        assert job_id
        log.info(f"SI-FN-02 layout={layout}, pk_type={pk_type.name}, target={target}, job_id={job_id}")
        progress = self._wait_for_import(url, job_id, db_name)
        self._retain_import_resources = False
        assert progress["state"] == "Completed", progress
        assert progress["importedRows"] == len(expected), progress
        assert self.wait_for_index_ready(client, target, index_name="dst_vec_idx", timeout=120)

        # Step 5: Check every surviving value and explicitly check deleted IDs, before and after reload.
        self._assert_rows(client, target, expected, filter_expr="")
        assert (
            self.get(client, target, ids=sorted(deleted_pks), output_fields=FIELDS, consistency_level="Strong")[0] == []
        )
        self.release_collection(client, target)
        assert self.get_load_state(client, target)[0]["state"].name == "NotLoad"
        self.load_collection(client, target)
        assert self.get_load_state(client, target)[0]["state"].name == "Loaded"
        self._assert_rows(client, target, expected, filter_expr="")
        assert (
            self.get(client, target, ids=sorted(deleted_pks), output_fields=FIELDS, consistency_level="Strong")[0] == []
        )
        for objects in captured_objects:
            assert_snapshot_objects_unchanged(store, bucket, objects)

    @pytest.mark.tags(CaseLabel.L1)
    @pytest.mark.parametrize("layout", ["referenced", "self_contained"])
    @pytest.mark.parametrize(
        "pk_type", [pytest.param(DataType.INT64, id="int64"), pytest.param(DataType.VARCHAR, id="varchar")]
    )
    def test_snapshot_import_preserves_reinserts_and_target_rows(
        self, snapshot_reinsert_resources, layout, pk_type, db_name
    ):
        """
        target: SI-FN-03, keep source reinserts and isolate existing target rows from source deletes
        method: seed target; source insert/delete/reinsert; capture; manual Import; Commit; compare and reload
        expected: 16 target rows before Commit; 128 exact rows after; importedRows=112, not a physical-file audit
        """
        client, source, target, snapshot, store, bucket, export_prefix = snapshot_reinsert_resources
        url = cf.param_info.param_uri or f"http://{cf.param_info.param_host}:{cf.param_info.param_port}"
        api_key = cf.param_info.param_token

        # Step 1: Prepare independent truth for original, reinserted and target-existing rows.
        self._create_collection(client, target, "dst_vec_idx", pk_type=pk_type, shards_num=1)
        rows = [
            {
                "id": i if pk_type == DataType.INT64 else f"pk_{i:03d}",
                "source_uid": f"src_{i}",
                "score": i * 10,
                "flag": i % 2 == 0,
                "tag": f"tag_{i}",
                "vec": [(i * DIM + j) / 4096 for j in range(DIM)],
            }
            for i in range(128)
        ]
        reinserted = deepcopy(rows[16:32])
        for row in reinserted:
            row.update(source_uid=f"new_{row['id']}", score=-100, flag=not row["flag"], tag="reinserted")
            row["vec"] = [value + 2 for value in row["vec"]]
        sentinels = deepcopy(rows[:16])
        for row in sentinels:
            row.update(source_uid=f"target_{row['id']}", score=-200, flag=not row["flag"], tag="target_existing")
            row["vec"] = [value + 4 for value in row["vec"]]
        deleted_pks = {row["id"] for row in rows[:32]}
        expected_source = {row["id"]: row for row in deepcopy(reinserted + rows[32:])}
        expected_before = {row["id"]: row for row in deepcopy(sentinels)}
        expected_after = {**deepcopy(expected_before), **deepcopy(expected_source)}

        # Step 2: Seed target BEFORE source deletes so a wrongly replayed delete is observable.
        assert self.insert(client, target, deepcopy(sentinels))[0]["insert_count"] == len(sentinels)
        self.flush(client, target)
        self.load_collection(client, target)
        self._assert_rows(client, target, expected_before, filter_expr="")

        # Step 3: Require old + new source rows and applicable L0 in the captured snapshot.
        raw_rows = len(rows) + len(reinserted)
        metadata_uri, source_objects = self._capture_snapshot_with_l0(
            client,
            source,
            target,
            snapshot,
            store,
            bucket,
            db_name,
            rows,
            deleted_pks,
            pk_type=pk_type,
            case_id="SI-FN-03",
            reinserted=reinserted,
        )
        self.load_collection(client, source)
        self._assert_rows(client, source, expected_source, filter_expr="")
        captured_objects = [source_objects]
        if layout == "self_contained":
            self._retain_import_resources = True
            submit, export_id, self._retain_import_resources = export_snapshot(
                url, source, snapshot, export_prefix, db_name, api_key
            )
            assert export_id, submit
            exported = wait_for_snapshot_export(url, export_id, db_name, api_key)
            self._retain_import_resources = False
            assert submit["code"] == 0, submit
            assert exported["state"] == "ExportSnapshotCompleted", exported
            assert exported["collectionName"] == source and exported["snapshotName"] == snapshot
            metadata_uri = exported["snapshotMetadataURI"]
            _, segments, objects, deleted = read_snapshot_inventory(store, bucket, metadata_uri, layout, pk_type)
            assert sum(s["num_of_rows"] for s in segments if s["segment_level"] != 1) == raw_rows
            assert deleted == deleted_pks
            captured_objects.append(objects)

        # Step 4: Import without publishing; existing target rows must remain the only visible rows.
        response = self._request_snapshot_import(
            url,
            target,
            metadata_uri,
            db_name,
            options={"backup": "true", "source_type": "snapshot", "auto_commit": "false"},
        )
        assert response["code"] == 0, response
        job_id = response["data"]["jobId"]
        assert job_id
        log.info(f"SI-FN-03 layout={layout}, pk_type={pk_type.name}, target={target}, job_id={job_id}")
        progress = self._wait_for_import(url, job_id, db_name, expected_state="Uncommitted")
        self._retain_import_resources = progress["state"] not in ("Completed", "Failed")
        assert progress["state"] == "Uncommitted", progress
        assert progress["importedRows"] == len(expected_source), progress
        self._assert_rows(client, target, expected_before, filter_expr="")

        # Step 5: Commit the same job and compare all three PK groups, then repeat after reload.
        response = commit_import(url=url, job_id=job_id, db_name=db_name, api_key=api_key, timeout=30).json()
        assert response["code"] == 0, response
        progress = self._wait_for_import(url, job_id, db_name)
        self._retain_import_resources = False
        assert progress["state"] == "Completed", progress
        assert progress["importedRows"] == len(expected_source), progress
        assert self.wait_for_index_ready(client, target, index_name="dst_vec_idx", timeout=120)
        self._assert_rows(client, target, expected_after, filter_expr="")
        self.release_collection(client, target)
        assert self.get_load_state(client, target)[0]["state"].name == "NotLoad"
        self.load_collection(client, target)
        assert self.get_load_state(client, target)[0]["state"].name == "Loaded"
        self._assert_rows(client, target, expected_after, filter_expr="")
        for objects in captured_objects:
            assert_snapshot_objects_unchanged(store, bucket, objects)

    @pytest.mark.tags(CaseLabel.L1)
    def test_snapshot_import_preserves_source_upsert(self, snapshot_resources, db_name):
        """
        target: Preserve a source Upsert through Snapshot Import
        method: Insert and flush two rows, Upsert one PK, then capture and import the snapshot
        expected: The replacement and untouched row match on the target, including their vectors
        """
        client, source, target, snapshot = snapshot_resources
        self._create_collection(
            client, source, "src_vec_idx", shards_num=1, properties={"collection.autocompaction.enabled": "false"}
        )
        self._create_collection(client, target, "dst_vec_idx", shards_num=1)
        original, untouched = self._snapshot_lifecycle_rows([10, 11], "original")
        replacement = self._snapshot_lifecycle_rows([10], "updated")[0]
        replacement["vec"] = [value + 1 for value in original["vec"]]
        expected = {row["id"]: row for row in (replacement, untouched)}

        assert self.insert(client, source, [original, untouched])[0]["insert_count"] == 2
        self.flush(client, source)
        assert self.upsert(client, source, [replacement])[0]["upsert_count"] == 1
        self.flush(client, source)
        self.load_collection(client, source)
        self._assert_rows(client, source, expected, filter_expr="")

        self.create_snapshot(client, snapshot, source, db_name=db_name, compaction_protection_seconds=3600)
        uri = self.describe_snapshot(client, snapshot, source, db_name=db_name)[0].s3_location
        url = cf.param_info.param_uri or f"http://{cf.param_info.param_host}:{cf.param_info.param_port}"
        response = self._request_snapshot_import(
            url,
            target,
            uri,
            db_name,
            options={"backup": "true", "source_type": "snapshot", "auto_commit": "true"},
        )
        assert response["code"] == 0, response
        progress = self._wait_for_import(url, response["data"]["jobId"], db_name)
        self._retain_import_resources = progress["state"] not in ("Completed", "Failed")
        assert progress["state"] == "Completed", progress
        assert progress["importedRows"] == len(expected), progress
        self.load_collection(client, target)
        self._assert_rows(client, target, expected, filter_expr="")

    @pytest.mark.tags(CaseLabel.L1)
    @pytest.mark.parametrize("layout", ["referenced", "self_contained"])
    def test_snapshot_import_isolates_partition_deletes(self, snapshot_partition_resources, layout, db_name):
        """
        target: SI-FN-05, preserve source L0 partition scope when target routing changes
        method: delete A/10 only; require captured L0; import the same snapshot with split and merged mappings
        expected: A/10 absent, B/10 and all controls intact; 129 exact rows after Import and reload
        """
        client, source, targets, snapshot, store, bucket, export_prefix = snapshot_partition_resources
        url = cf.param_info.param_uri or f"http://{cf.param_info.param_host}:{cf.param_info.param_port}"
        api_key = cf.param_info.param_token

        # Step 1: Prepare the three-shard target collections and named partitions.
        target_fields = []
        for target in targets:
            self._create_collection(client, target, "dst_vec_idx", shards_num=3)
            info = self.describe_collection(client, target)[0]
            assert info["num_shards"] == 3
            target_fields.append(info["fields"])
            for partition in ("X", "Y"):
                self.create_partition(client, target, partition)

        # Step 2: A and B share PK=10, but every payload differs; controls do not overlap.
        rows = {}
        for partition, base in (("A", 100), ("B", 200)):
            rows[partition] = [
                {
                    "id": pk,
                    "source_uid": f"{partition}_{pk}",
                    "score": base * 1000 + pk,
                    "flag": partition == "A",
                    "tag": partition,
                    "vec": [(base + pk + j) / 4096 for j in range(DIM)],
                }
                for pk in [10, *range(base, base + 64)]
            ]
        expected_a = {r["id"]: deepcopy(r) for r in rows["A"] if r["id"] != 10}
        expected_b = {r["id"]: deepcopy(r) for r in rows["B"]}
        expected_all = {**expected_a, **expected_b}
        # Step 3: Recreate the two-shard, A/B source until the snapshot captures A-only L0.
        for attempt in range(1, 4):
            self._create_collection(client, source, "src_vec_idx", shards_num=2)
            source_info = self.describe_collection(client, source)[0]
            assert source_info["num_shards"] == 2
            assert all(fields == source_info["fields"] for fields in target_fields)
            for partition in ("A", "B"):
                self.create_partition(client, source, partition)
                result = self.insert(client, source, deepcopy(rows[partition]), partition_name=partition)[0]
                assert result["insert_count"] == 65
            self.flush(client, source)
            self.load_collection(client, source)
            for partition in ("A", "B"):
                self._assert_rows(client, source, {r["id"]: r for r in rows[partition]}, partition_names=[partition])
            assert self.delete(client, source, ids=[10], partition_name="A")[0]["delete_count"] == 1
            self.create_snapshot(client, snapshot, source, db_name=db_name, compaction_protection_seconds=3600)
            metadata_uri = self.describe_snapshot(client, snapshot, source, db_name=db_name)[0].s3_location
            metadata, data, deletes, objects = read_snapshot_partition_inventory(
                store, bucket, metadata_uri, allow_empty=True
            )
            evidence = (
                f"SI-FN-05 L0 fixture attempt={attempt}, source_id={source_info['collection_id']}, "
                f"raw_rows={sum(s['num_of_rows'] for s in data)}, deletes={deletes}"
            )
            if self._partition_delete_fixture_ready(metadata, data, deletes):
                log.info(f"{evidence}, captured")
                break
            log.warning(f"{evidence}, incomplete")
            self._discard_l0_source(client, source, (snapshot,), db_name)
        else:
            pytest.fail(f"{evidence}. L0 fixture preparation failed; Import was not submitted")
        self._assert_rows(client, source, expected_a, partition_names=["A"])
        self._assert_rows(client, source, expected_b, partition_names=["B"])
        captured_objects = [objects]
        if layout == "self_contained":
            self._retain_import_resources = True
            submit, export_id, self._retain_import_resources = export_snapshot(
                url, source, snapshot, export_prefix, db_name, api_key
            )
            assert export_id, submit
            exported = wait_for_snapshot_export(url, export_id, db_name, api_key)
            self._retain_import_resources = False
            assert submit["code"] == 0, submit
            assert exported["state"] == "ExportSnapshotCompleted", exported
            assert exported["collectionName"] == source and exported["snapshotName"] == snapshot
            metadata_uri = exported["snapshotMetadataURI"]
            exported_meta, exported_data, exported_deletes, objects = read_snapshot_partition_inventory(
                store, bucket, metadata_uri, layout
            )
            assert exported_meta["collection"]["partitions"] == metadata["collection"]["partitions"]
            assert self._partition_delete_fixture_ready(exported_meta, exported_data, exported_deletes)
            assert exported_deletes == deletes
            source_scopes = {(s["segment_id"], s["partition_id"], s["channel_name"], s["num_of_rows"]) for s in data}
            assert source_scopes == {
                (s["segment_id"], s["partition_id"], s["channel_name"], s["num_of_rows"]) for s in exported_data
            }
            captured_objects.append(objects)

        # Step 4: Reuse this exact snapshot for separate and many-to-one destinations.
        for target, b_destination in zip(targets, ("Y", "X")):
            mapping = {name: "X" for name in metadata["collection"]["partitions"]}
            mapping["B"] = b_destination  # Includes the empty source _default partition.
            response = self._request_snapshot_import(
                url,
                target,
                metadata_uri,
                db_name,
                options={
                    "backup": "true",
                    "source_type": "snapshot",
                    "auto_commit": "true",
                    "partition_mapping": json.dumps(mapping),
                },
            )
            assert response["code"] == 0, response
            job_id = response["data"]["jobId"]
            assert job_id
            log.info(f"SI-FN-05 layout={layout}, target={target}, mapping={mapping}, job_id={job_id}")
            progress = self._wait_for_import(url, job_id, db_name)
            self._retain_import_resources = False
            assert progress["state"] == "Completed" and progress["importedRows"] == 129, progress
            assert self.wait_for_index_ready(client, target, index_name="dst_vec_idx", timeout=120)
            expected_partitions = {
                "X": expected_a if b_destination == "Y" else expected_all,
                "Y": expected_b if b_destination == "Y" else {},
                "_default": {},
            }

            # Step 5: Full payload/count checks by partition, then repeat after release/load.
            self.load_collection(client, target)
            for reload in (False, True):
                if reload:
                    self.release_collection(client, target)
                    assert self.get_load_state(client, target)[0]["state"].name == "NotLoad"
                    self.load_collection(client, target)
                    assert self.get_load_state(client, target)[0]["state"].name == "Loaded"
                for partition, expected in expected_partitions.items():
                    self._assert_rows(client, target, expected, partition_names=[partition])
                self._assert_rows(client, target, expected_all)
        for objects in captured_objects:
            assert_snapshot_objects_unchanged(store, bucket, objects)

    @pytest.mark.tags(CaseLabel.L2)
    @pytest.mark.parametrize("layout", ["referenced", "self_contained"])
    @pytest.mark.parametrize(
        "target_shards",
        [
            pytest.param(None, id="default_shards"),
            pytest.param(1, id="fewer_shards"),
            pytest.param(3, id="more_shards"),
        ],
    )
    def test_snapshot_import_routes_all_source_partitions(
        self, snapshot_routing_resources, layout, target_shards, db_name
    ):
        """
        target: SI-FN-06, import every source partition into the default or named destination without mapping
        method: snapshot A/B/C plus empty partitions; import twice under default/fewer/more target shards
        expected: 96 exact imported rows in the destination; PK-routed DML on three shards leaves 93 exact rows
        """
        client, source, targets, snapshot, store, bucket, export_prefix = snapshot_routing_resources
        url = cf.param_info.param_uri or f"http://{cf.param_info.param_host}:{cf.param_info.param_port}"
        api_key = cf.param_info.param_token

        # Step 1: Freeze 96 unique rows across A/B/C; leave _default and empty_source empty.
        self._create_collection(client, source, "src_vec_idx", shards_num=2)
        for partition in ("A", "B", "C", "empty_source"):
            self.create_partition(client, source, partition)
        source_info = self.describe_collection(client, source)[0]
        assert source_info["num_shards"] == 2
        expected = {}
        for partition, start in (("A", 0), ("B", 32), ("C", 64)):
            rows = [
                {
                    "id": pk,
                    "source_uid": f"{partition}_{pk}",
                    "score": pk * 10,
                    "flag": pk % 2 == 0,
                    "tag": partition,
                    "vec": [(pk * DIM + j) / 4096 for j in range(DIM)],
                }
                for pk in range(start, start + 32)
            ]
            expected.update({row["id"]: deepcopy(row) for row in rows})
            assert self.insert(client, source, deepcopy(rows), partition_name=partition)[0]["insert_count"] == 32
        self.flush(client, source)

        # Step 2: Prove the snapshot captures every data partition and both empty partitions.
        self.create_snapshot(client, snapshot, source, db_name=db_name, compaction_protection_seconds=3600)
        metadata_uri = self.describe_snapshot(client, snapshot, source, db_name=db_name)[0].s3_location
        metadata, data, deletes, objects = read_snapshot_partition_inventory(
            store, bucket, metadata_uri, case_id="SI-FN-06"
        )
        self._assert_routing_snapshot_input(metadata, data, deletes)
        captured_objects = [objects]
        if layout == "self_contained":
            self._retain_import_resources = True
            submit, export_id, self._retain_import_resources = export_snapshot(
                url, source, snapshot, export_prefix, db_name, api_key
            )
            assert export_id, submit
            exported = wait_for_snapshot_export(url, export_id, db_name, api_key)
            self._retain_import_resources = False
            assert submit["code"] == 0, submit
            assert exported["state"] == "ExportSnapshotCompleted", exported
            assert exported["collectionName"] == source and exported["snapshotName"] == snapshot
            metadata_uri = exported["snapshotMetadataURI"]
            exported_meta, exported_data, exported_deletes, objects = read_snapshot_partition_inventory(
                store, bucket, metadata_uri, layout, case_id="SI-FN-06"
            )
            self._assert_routing_snapshot_input(exported_meta, exported_data, exported_deletes)
            assert exported_meta["collection"]["partitions"] == metadata["collection"]["partitions"]
            assert {(s["segment_id"], s["partition_id"], s["num_of_rows"]) for s in exported_data} == {
                (s["segment_id"], s["partition_id"], s["num_of_rows"]) for s in data
            }
            captured_objects.append(objects)

        # Step 3: Default-shard variant genuinely omits shards_num; record the actual value.
        shard_options = {} if target_shards is None else {"shards_num": target_shards}
        for target, partition_name in zip(targets, (None, "X")):
            self._create_collection(client, target, "dst_vec_idx", **shard_options)
            target_info = self.describe_collection(client, target)[0]
            assert target_info["fields"] == source_info["fields"]
            actual_shards = target_info["num_shards"]
            assert actual_shards > 0
            if target_shards is not None:
                assert actual_shards == target_shards
            for partition in ("X", "Y"):
                self.create_partition(client, target, partition)
            assert set(self.list_partitions(client, target)[0]) == {"_default", "X", "Y"}

            # Step 4: No partition_mapping. Omitted SDK partition_name serializes as an empty name.
            destination = "_default" if partition_name is None else partition_name
            partition_options = {} if partition_name is None else {"partition_name": partition_name}
            response = self._request_snapshot_import(
                url,
                target,
                metadata_uri,
                db_name,
                options={"backup": "true", "source_type": "snapshot", "auto_commit": "true"},
                **partition_options,
            )
            assert response["code"] == 0, response
            job_id = response["data"]["jobId"]
            assert job_id
            log.info(
                f"SI-FN-06 layout={layout}, requested_shards={target_shards}, actual_shards={actual_shards}, "
                f"destination={destination}, target={target}, job_id={job_id}"
            )
            progress = self._wait_for_import(url, job_id, db_name)
            self._retain_import_resources = False
            assert progress["state"] == "Completed" and progress["importedRows"] == len(expected), progress
            assert self.wait_for_index_ready(client, target, index_name="dst_vec_idx", timeout=120)

            # Step 5: All fields/count by partition and collection, repeated after release/load.
            self.load_collection(client, target)
            for reload in (False, True):
                if reload:
                    self.release_collection(client, target)
                    assert self.get_load_state(client, target)[0]["state"].name == "NotLoad"
                    self.load_collection(client, target)
                    assert self.get_load_state(client, target)[0]["state"].name == "Loaded"
                assert set(self.list_partitions(client, target)[0]) == {"_default", "X", "Y"}
                for partition in ("_default", "X", "Y"):
                    partition_rows = expected if partition == destination else {}
                    self._assert_rows(client, target, partition_rows, partition_names=[partition])
                self._assert_rows(client, target, expected)
            assert self.describe_collection(client, target)[0]["num_shards"] == actual_shards

            # Step 6: Exercise PK-routed writes on all three shards, using PKs that changed shard.
            if target_shards == 3:
                candidates = [[] for _ in range(actual_shards)]
                for pk in sorted(expected):
                    digest = murmurhash3_32(pk.to_bytes(8, "little", signed=True), positive=True) & 0x7FFFFFFF
                    shard = digest % actual_shards
                    if shard != digest % source_info["num_shards"]:
                        candidates[shard].append(pk)
                assert all(len(pks) >= 2 for pks in candidates), candidates

                deleted = [pks[0] for pks in candidates]
                updates = [deepcopy(expected[pks[1]]) for pks in candidates]
                for row in updates:
                    row["score"] = -row["score"] - 1
                    row["vec"] = [value + 4.0 for value in row["vec"]]
                result = self.delete(client, target, ids=deleted, partition_name=destination)[0]
                assert result["delete_count"] == len(deleted)
                result = self.upsert(client, target, deepcopy(updates), partition_name=destination)[0]
                assert result["upsert_count"] == len(updates)
                self.flush(client, target)

                after_dml = {pk: row for pk, row in expected.items() if pk not in deleted}
                after_dml.update({row["id"]: row for row in updates})
                self._assert_rows(client, target, after_dml)
                self.release_collection(client, target)
                self.load_collection(client, target)
                self._assert_rows(client, target, after_dml, partition_names=[destination])
                self._assert_rows(client, target, after_dml)
                log.info(
                    f"SI-FN-06 verified routed DML: layout={layout}, destination={destination}, "
                    f"job_id={job_id}, deleted_by_shard={deleted}, upserted_by_shard={[row['id'] for row in updates]}"
                )
        for objects in captured_objects:
            assert_snapshot_objects_unchanged(store, bucket, objects)

    @pytest.mark.tags(CaseLabel.L1)
    @pytest.mark.parametrize("layout", ["referenced", "self_contained"])
    @pytest.mark.parametrize("with_delete", [False, True], ids=["no_delete", "with_delete"])
    def test_snapshot_import_explicit_partition_mapping(self, snapshot_mapping_resources, layout, with_delete, db_name):
        """
        target: SI-FN-08, complete explicit partition permutation and many-to-one mapping
        method: snapshot A/B/C plus empty partitions; map into two targets; manually commit each job
        expected: exact partition PKs/payloads, no rows before commit; deleted A rows stay absent after both mappings
        """
        client, source, targets, snapshot, export_prefix = snapshot_mapping_resources
        url = cf.param_info.param_uri or f"http://{cf.param_info.param_host}:{cf.param_info.param_port}"
        api_key = cf.param_info.param_token

        # Step 1: Ordinary collections with matching FieldIDs and precreated target partitions.
        self._create_collection(client, source, "src_vec_idx", shards_num=2)
        for partition in ("A", "B", "C", "Empty"):
            self.create_partition(client, source, partition)
        source_fields = self.describe_collection(client, source)[0]["fields"]
        for target in targets:
            self._create_collection(client, target, "dst_vec_idx", shards_num=3)
            assert self.describe_collection(client, target)[0]["fields"] == source_fields
            for partition in ("X", "Y", "Z"):
                self.create_partition(client, target, partition)
            self.load_collection(client, target)

        # Step 2: Freeze unique PK/payload truth; delete only A/0..7 in the deletion variant.
        rows = {
            partition: [
                {
                    "id": pk,
                    "source_uid": f"{partition}_{pk}",
                    "score": pk * 10,
                    "flag": pk % 2 == 0,
                    "tag": partition,
                    "vec": [(pk * DIM + j) / 4096 for j in range(DIM)],
                }
                for pk in range(start, start + 32)
            ]
            for partition, start in (("A", 0), ("B", 32), ("C", 64))
        }
        deleted = set(range(8)) if with_delete else set()
        expected_source = {
            name: {r["id"]: deepcopy(r) for r in values if r["id"] not in deleted} for name, values in rows.items()
        }
        expected_all = {pk: row for values in expected_source.values() for pk, row in values.items()}
        for partition, values in rows.items():
            assert self.insert(client, source, deepcopy(values), partition_name=partition)[0]["insert_count"] == 32
        self.flush(client, source)
        self.load_collection(client, source)
        for partition, values in rows.items():
            self._assert_rows(client, source, {r["id"]: r for r in values}, partition_names=[partition])
        if with_delete:
            assert self.delete(client, source, ids=sorted(deleted), partition_name="A")[0]["delete_count"] == 8
            self.flush(client, source)
        for partition, expected in expected_source.items():
            self._assert_rows(client, source, expected, partition_names=[partition])

        # Step 3: Verify source through public queries, then snapshot once; no physical-file inspection.
        source_partitions = set(self.list_partitions(client, source)[0])
        assert source_partitions == {"A", "B", "C", "Empty", "_default"}
        for partition in ("Empty", "_default"):
            self._assert_rows(client, source, {}, partition_names=[partition])
        self._assert_rows(client, source, expected_all)
        self.create_snapshot(client, snapshot, source, db_name=db_name)
        metadata_uri = self.describe_snapshot(client, snapshot, source, db_name=db_name)[0].s3_location
        assert metadata_uri
        if layout == "self_contained":
            self._retain_import_resources = True
            submit, export_id, self._retain_import_resources = export_snapshot(
                url, source, snapshot, export_prefix, db_name, api_key
            )
            assert export_id, submit
            exported = wait_for_snapshot_export(url, export_id, db_name, api_key)
            self._retain_import_resources = False
            assert submit["code"] == 0, submit
            assert exported["state"] == "ExportSnapshotCompleted", exported
            assert exported["collectionName"] == source and exported["snapshotName"] == snapshot
            metadata_uri = exported["snapshotMetadataURI"]
            assert metadata_uri

        # Step 4: Two independent destinations; all source names, including empty ones, are mapped.
        permuted = {"A": "Y", "B": "Z", "C": "X", "Empty": "X", "_default": "X"}
        merged = {name: "X" for name in source_partitions}
        expected_permuted = {
            "X": expected_source["C"],
            "Y": expected_source["A"],
            "Z": expected_source["B"],
            "_default": {},
        }
        expected_merged = {"X": expected_all, "Y": {}, "Z": {}, "_default": {}}
        for target, mapping, expected_partitions in zip(
            targets, (permuted, merged), (expected_permuted, expected_merged)
        ):
            assert set(mapping) == set(source_partitions)
            assert set(self.list_partitions(client, target)[0]) == set(expected_partitions)
            response = self._request_snapshot_import(
                url,
                target,
                metadata_uri,
                db_name,
                options={
                    "backup": "true",
                    "source_type": "snapshot",
                    "auto_commit": "false",
                    "partition_mapping": json.dumps(mapping),
                },
            )
            assert response["code"] == 0, response
            job_id = response["data"]["jobId"]
            assert job_id
            log.info(
                f"SI-FN-08 layout={layout}, with_delete={with_delete}, target={target}, mapping={mapping}, job_id={job_id}"
            )
            progress = self._wait_for_import(url, job_id, db_name, expected_state="Uncommitted")
            self._retain_import_resources = progress["state"] not in ("Completed", "Failed")
            assert progress["state"] == "Uncommitted" and progress["importedRows"] == len(expected_all), progress
            for partition in expected_partitions:
                self._assert_rows(client, target, {}, partition_names=[partition])
            self._assert_rows(client, target, {})

            # Step 5: Commit this same job once, then check every destination before and after reload.
            response = commit_import(url=url, job_id=job_id, db_name=db_name, api_key=api_key, timeout=30).json()
            assert response["code"] == 0, response
            progress = self._wait_for_import(url, job_id, db_name)
            self._retain_import_resources = False
            assert progress["state"] == "Completed" and progress["importedRows"] == len(expected_all), progress
            assert self.wait_for_index_ready(client, target, index_name="dst_vec_idx", timeout=120)
            for reload in (False, True):
                if reload:
                    self.release_collection(client, target)
                    assert self.get_load_state(client, target)[0]["state"].name == "NotLoad"
                    self.load_collection(client, target)
                    assert self.get_load_state(client, target)[0]["state"].name == "Loaded"
                assert set(self.list_partitions(client, target)[0]) == set(expected_partitions)
                for partition, expected in expected_partitions.items():
                    self._assert_rows(client, target, expected, partition_names=[partition])
                self._assert_rows(client, target, expected_all)

    @pytest.mark.tags(CaseLabel.L2)
    @pytest.mark.parametrize("layout", ["referenced", "self_contained"])
    @pytest.mark.parametrize("field_change", ["renamed", "swapped"])
    def test_snapshot_import_field_id_correspondence(self, snapshot_field_id_resources, layout, field_change, db_name):
        """
        target: SI-FN-09, source columns follow actual FieldIDs rather than field names
        method: rename age or swap age/score declarations; verify IDs via describe; Import and query/reload
        expected: renamed age_copy=i; swapped score=i and age=1000+i; all 128 PKs and vectors preserved
        """
        client, source, target, snapshot, export_prefix = snapshot_field_id_resources
        url = cf.param_info.param_uri or f"http://{cf.param_info.param_host}:{cf.param_info.param_port}"
        api_key = cf.param_info.param_token
        target_scalars = ("age_copy", "score") if field_change == "renamed" else ("score", "age")
        target_to_source = (
            {"age_copy": "age", "score": "score"} if field_change == "renamed" else {"score": "age", "age": "score"}
        )

        # Step 1: Request the schema shapes, then verify real IDs instead of assuming allocation order.
        self._create_field_id_collection(client, source, ("age", "score"))
        self._create_field_id_collection(client, target, target_scalars)
        source_fields = {f["name"]: f for f in self.describe_collection(client, source)[0]["fields"]}
        target_fields = {f["name"]: f for f in self.describe_collection(client, target)[0]["fields"]}
        assert set(source_fields) == {"id", "age", "score", "vec"}
        assert set(target_fields) == {"id", *target_scalars, "vec"}
        source_ids = {name: f["field_id"] for name, f in source_fields.items()}
        target_ids = {name: f["field_id"] for name, f in target_fields.items()}
        assert len(set(source_ids.values())) == len(set(target_ids.values())) == 4
        assert source_fields["id"]["is_primary"] and target_fields["id"]["is_primary"]
        for name, dtype in (("id", DataType.INT64), ("vec", DataType.FLOAT_VECTOR)):
            assert source_ids[name] == target_ids[name], (source_ids, target_ids)
            assert source_fields[name]["type"] == target_fields[name]["type"] == dtype
        assert int(source_fields["vec"]["params"]["dim"]) == int(target_fields["vec"]["params"]["dim"]) == DIM
        for target_name, source_name in target_to_source.items():
            assert target_ids[target_name] == source_ids[source_name], (
                "FN-09 fixture FieldID correspondence not established",
                source_ids,
                target_ids,
            )
            assert target_fields[target_name]["type"] == source_fields[source_name]["type"] == DataType.INT64
        log.info(f"SI-FN-09 field_change={field_change}, source_ids={source_ids}, target_ids={target_ids}")

        # Step 2: Distinct scalar value ranges make a name-based remap visible in the query result.
        rows = [
            {
                "id": i,
                "age": i,
                "score": 1000 + i,
                "vec": [(i * DIM + j) / 4096 for j in range(DIM)],
            }
            for i in range(128)
        ]
        expected_source = {r["id"]: deepcopy(r) for r in rows}
        expected = {
            r["id"]: {
                "id": r["id"],
                "vec": deepcopy(r["vec"]),
                **{target_name: r[source_name] for target_name, source_name in target_to_source.items()},
            }
            for r in rows
        }
        assert self.insert(client, source, deepcopy(rows))[0]["insert_count"] == len(rows)
        self.flush(client, source)
        self.load_collection(client, source)
        self._assert_field_id_rows(client, source, expected_source, ("age", "score"))
        self.create_snapshot(client, snapshot, source, db_name=db_name)
        metadata_uri = self.describe_snapshot(client, snapshot, source, db_name=db_name)[0].s3_location
        assert metadata_uri
        if layout == "self_contained":
            self._retain_import_resources = True
            submit, export_id, self._retain_import_resources = export_snapshot(
                url, source, snapshot, export_prefix, db_name, api_key
            )
            assert export_id, submit
            exported = wait_for_snapshot_export(url, export_id, db_name, api_key)
            self._retain_import_resources = False
            assert submit["code"] == 0, submit
            assert exported["state"] == "ExportSnapshotCompleted", exported
            assert exported["collectionName"] == source and exported["snapshotName"] == snapshot
            metadata_uri = exported["snapshotMetadataURI"]
            assert metadata_uri

        # Step 3: Import without a field-name mapping; the schema's actual IDs define correspondence.
        response = self._request_snapshot_import(
            url,
            target,
            metadata_uri,
            db_name,
            options={"backup": "true", "source_type": "snapshot", "auto_commit": "true"},
        )
        assert response["code"] == 0, response
        job_id = response["data"]["jobId"]
        assert job_id
        log.info(f"SI-FN-09 layout={layout}, field_change={field_change}, target={target}, job_id={job_id}")
        progress = self._wait_for_import(url, job_id, db_name)
        self._retain_import_resources = False
        assert progress["state"] == "Completed" and progress["importedRows"] == len(expected), progress
        assert self.wait_for_index_ready(client, target, index_name="vec_idx", timeout=120)

        # Step 4: Verify every PK/scalar/vector and total count, then repeat after reload.
        self.load_collection(client, target)
        self._assert_field_id_rows(client, target, expected, target_scalars)
        self.release_collection(client, target)
        assert self.get_load_state(client, target)[0]["state"].name == "NotLoad"
        self.load_collection(client, target)
        assert self.get_load_state(client, target)[0]["state"].name == "Loaded"
        self._assert_field_id_rows(client, target, expected, target_scalars)

    @pytest.mark.tags(CaseLabel.L1)
    @pytest.mark.parametrize("layout", ["referenced", "self_contained"])
    def test_snapshot_import_combined_defaults(self, snapshot_default_resources, layout, db_name):
        """
        target: SI-FN-10, verify defaults for source-absent fields and preserve stored NULLs
        method: import mixed NULL/0/5 and false/empty controls into a compatible target
        expected: missing fields get their target default or NULL; stored values survive reload
        """
        client, source, target, snapshot, export_prefix = snapshot_default_resources
        source_specs = [
            ("keep_null", DataType.INT64, {"nullable": True}),
            ("bool_value", DataType.BOOL, {}),
            ("text_value", DataType.VARCHAR, {"max_length": 64}),
            ("array_value", DataType.ARRAY, {"element_type": DataType.INT64, "max_capacity": 8}),
        ]
        target_specs = [
            ("keep_null", DataType.INT64, {"nullable": True}),
            ("bool_value", DataType.BOOL, {"default_value": True}),
            ("text_value", DataType.VARCHAR, {"max_length": 64, "default_value": "fallback"}),
            ("array_value", DataType.ARRAY, {"element_type": DataType.INT64, "max_capacity": 8}),
            ("missing_default", DataType.INT64, {"default_value": 42}),
            ("missing_nullable", DataType.INT64, {"nullable": True}),
        ]
        # Step 1: Missing fields are appended after all common fields; verify actual IDs.
        source_fields = self._create_default_fields_collection(client, source, source_specs)
        target_fields = self._create_default_fields_collection(client, target, target_specs)
        source_ids = {f["field_id"] for f in source_fields.values()}
        assert len(source_ids) == len(source_fields)
        assert len({f["field_id"] for f in target_fields.values()}) == len(target_fields)
        for name, field in source_fields.items():
            assert target_fields[name]["field_id"] == field["field_id"]
            assert target_fields[name]["type"] == field["type"]
        for name in ("missing_default", "missing_nullable"):
            assert name not in source_fields and target_fields[name]["field_id"] not in source_ids
        assert source_fields["keep_null"].get("nullable") and "default_value" not in source_fields["keep_null"]
        assert target_fields["missing_default"]["default_value"].long_data == 42
        assert not target_fields["missing_default"].get("nullable", False)
        for name in ("keep_null", "missing_nullable"):
            assert target_fields[name].get("nullable") and "default_value" not in target_fields[name]
        assert target_fields["bool_value"]["default_value"].bool_data is True
        assert target_fields["text_value"]["default_value"].string_data == "fallback"

        # Step 2: NULL is explicit; zero/false/empty values must not be replaced by defaults.
        rows = [
            {
                "id": i,
                "vec": [(i * DIM + j) / 4096 for j in range(DIM)],
                "keep_null": (None, 0, 5)[i % 3],
                "bool_value": i % 2 != 0,
                "text_value": "" if i % 2 == 0 else f"text_{i}",
                "array_value": [] if i % 2 == 0 else [i, i + 1],
            }
            for i in range(128)
        ]
        expected = {
            row["id"]: {
                **deepcopy(row),
                "missing_default": 42,
                "missing_nullable": None,
            }
            for row in rows
        }
        source_scalars = tuple(spec[0] for spec in source_specs)
        target_scalars = tuple(spec[0] for spec in target_specs)
        assert self.insert(client, source, deepcopy(rows))[0]["insert_count"] == len(rows)
        self.flush(client, source)
        self.load_collection(client, source)
        self._assert_field_id_rows(client, source, {r["id"]: r for r in rows}, source_scalars, case_id="SI-FN-10")
        uri = self._default_snapshot_uri(client, source, snapshot, export_prefix, layout, db_name)

        # Step 3: One Import checks all valid rules in the same target collection.
        url = cf.param_info.param_uri or f"http://{cf.param_info.param_host}:{cf.param_info.param_port}"
        response = self._request_snapshot_import(
            url,
            target,
            uri,
            db_name,
            options={"backup": "true", "source_type": "snapshot", "auto_commit": "true"},
        )
        assert response["code"] == 0, response
        job_id = response["data"]["jobId"]
        assert job_id
        log.info(f"SI-FN-10 scenario=combined_success, layout={layout}, target={target}, job_id={job_id}")
        progress = self._wait_for_import(url, job_id, db_name)
        self._retain_import_resources = False
        assert progress["state"] == "Completed" and progress["importedRows"] == len(expected), progress
        assert self.wait_for_index_ready(client, target, index_name="vec_idx", timeout=120)
        self.load_collection(client, target)
        self._assert_field_id_rows(client, target, expected, target_scalars, case_id="SI-FN-10")
        self.release_collection(client, target)
        assert self.get_load_state(client, target)[0]["state"].name == "NotLoad"
        self.load_collection(client, target)
        assert self.get_load_state(client, target)[0]["state"].name == "Loaded"
        self._assert_field_id_rows(client, target, expected, target_scalars, case_id="SI-FN-10")

    @pytest.mark.tags(CaseLabel.L1)
    @pytest.mark.parametrize("layout", ["referenced", "self_contained"])
    def test_snapshot_import_rejects_nullable_mismatch_with_default(self, snapshot_default_resources, layout, db_name):
        """
        target: SI-FN-10, reject a stored nullable field mapped to a non-nullable field with a default
        method: import a snapshot containing a stored NULL into a target with default 42 and an existing row
        expected: reject at admission without creating a job; the existing row and schema survive reload
        """
        self._check_snapshot_required_field_rejection(
            snapshot_default_resources, layout, "nullable_mismatch_with_default", db_name
        )

    @pytest.mark.tags(CaseLabel.L2)
    @pytest.mark.parametrize("layout", ["referenced", "self_contained"])
    @pytest.mark.parametrize("error_kind", ["missing_required", "null_required"])
    def test_snapshot_import_required_field_rejection(self, snapshot_default_resources, layout, error_kind, db_name):
        """
        target: SI-FN-10, isolate missing-required and stored-NULL/non-nullable rejection
        method: import one invalid source into a required-field target containing a sentinel
        expected: matching schema error, no partial publication; sentinel and target schema unchanged after reload
        """
        self._check_snapshot_required_field_rejection(snapshot_default_resources, layout, error_kind, db_name)

    def _check_snapshot_required_field_rejection(self, snapshot_default_resources, layout, error_kind, db_name):
        client, source, target, snapshot, export_prefix = snapshot_default_resources
        target_default = error_kind == "nullable_mismatch_with_default"
        source_specs = (
            [] if error_kind == "missing_required" else [("required_value", DataType.INT64, {"nullable": True})]
        )
        source_fields = self._create_default_fields_collection(client, source, source_specs)
        target_specs = [("required_value", DataType.INT64, {"default_value": 42} if target_default else {})]
        target_fields = self._create_default_fields_collection(client, target, target_specs)
        for name, field in source_fields.items():
            assert target_fields[name]["field_id"] == field["field_id"]
            assert target_fields[name]["type"] == field["type"]
        assert not target_fields["required_value"].get("nullable", False)
        if target_default:
            assert target_fields["required_value"]["default_value"].long_data == 42
        else:
            assert "default_value" not in target_fields["required_value"]
        if error_kind == "missing_required":
            assert "required_value" not in source_fields
            assert target_fields["required_value"]["field_id"] not in {
                field["field_id"] for field in source_fields.values()
            }
        else:
            assert source_fields["required_value"].get("nullable")
            assert "default_value" not in source_fields["required_value"]

        # Step 1: Snapshot input is independently queryable in its legal source schema.
        rows = [{"id": i, "vec": [(i * DIM + j) / 4096 for j in range(DIM)]} for i in range(128)]
        if source_specs:
            for row in rows:
                row["required_value"] = None if row["id"] == 127 else (0, 5)[row["id"] % 2]
        assert self.insert(client, source, deepcopy(rows))[0]["insert_count"] == len(rows)
        self.flush(client, source)
        self.load_collection(client, source)
        self._assert_field_id_rows(
            client, source, {r["id"]: r for r in rows}, tuple(s[0] for s in source_specs), case_id="SI-FN-10"
        )
        uri = self._default_snapshot_uri(client, source, snapshot, export_prefix, layout, db_name)

        # Step 2: A disjoint existing row must survive rejection; none of the new PKs may become visible.
        sentinel = {"id": 10000, "vec": [0.5] * DIM, "required_value": 777}
        assert self.insert(client, target, [deepcopy(sentinel)])[0]["insert_count"] == 1
        self.flush(client, target)
        self.load_collection(client, target)
        expected = {sentinel["id"]: sentinel}
        self._assert_field_id_rows(client, target, expected, ("required_value",), case_id="SI-FN-10")
        schema_before = self.describe_collection(client, target)[0]["fields"]
        url = cf.param_info.param_uri or f"http://{cf.param_info.param_host}:{cf.param_info.param_port}"

        # Nullable mismatches must be rejected before a job is admitted.
        if source_specs:
            self._assert_snapshot_import_admission_rejected(
                url, target, uri, db_name, r"nullable mismatch for field required_value .*source true, target false"
            )
        else:
            response = self._request_snapshot_import(
                url,
                target,
                uri,
                db_name,
                options={"backup": "true", "source_type": "snapshot", "auto_commit": "true"},
            )
            assert response["code"] == 0, response
            job_id = response["data"]["jobId"]
            assert job_id
            progress = self._wait_for_import(url, job_id, db_name, expected_state="Failed")
            self._retain_import_resources = progress["state"] not in ("Completed", "Failed")
            assert progress["state"] == "Failed", progress
            assert "no binlog for field:required_value" in progress.get("reason", "").lower(), progress
        # Step 4: Check the whole target, not just the sentinel PK; repeat after reload.
        self._assert_field_id_rows(client, target, expected, ("required_value",), case_id="SI-FN-10")
        self.release_collection(client, target)
        assert self.get_load_state(client, target)[0]["state"].name == "NotLoad"
        self.load_collection(client, target)
        assert self.get_load_state(client, target)[0]["state"].name == "Loaded"
        self._assert_field_id_rows(client, target, expected, ("required_value",), case_id="SI-FN-10")
        assert self.describe_collection(client, target)[0]["fields"] == schema_before

    @pytest.mark.tags(CaseLabel.L2)
    @pytest.mark.parametrize("layout", ["referenced", "self_contained"])
    @pytest.mark.parametrize("scenario", ["source_extra", "missing_dynamic", "stored_dynamic"])
    def test_snapshot_import_dynamic_fields(self, snapshot_dynamic_resources, layout, scenario, db_name):
        """
        target: SI-FN-11, ignore source-only columns and fill/preserve dynamic JSON
        method: snapshot three source schemas; import into dynamic targets; query full JSON and selected keys; reload
        expected: extra ordinary column is not promoted; missing dynamic data is empty; stored values/types survive
        """
        client, source, target, snapshot, export_prefix = snapshot_dynamic_resources

        # Step 1: Matching creation order preserves $meta correspondence; add source_extra afterwards.
        # Public DescribeCollection hides $meta, so only inspect ordinary fields and the dynamic flag here.
        self._create_dynamic_import_collection(client, source, dynamic=scenario != "missing_dynamic")
        self._create_dynamic_import_collection(client, target, dynamic=True)
        if scenario == "source_extra":
            self.add_collection_field(client, source, "source_extra", DataType.INT64, nullable=True)
        source_schema = self.describe_collection(client, source)[0]
        target_schema = self.describe_collection(client, target)[0]
        source_fields = {f["name"]: f for f in source_schema["fields"]}
        target_fields = {f["name"]: f for f in target_schema["fields"]}
        assert target_schema["enable_dynamic_field"] is True
        assert source_schema["enable_dynamic_field"] == (scenario != "missing_dynamic")
        assert set(target_fields) == {"id", "vec"}
        expected_source_fields = {"id", "vec", "source_extra"} if scenario == "source_extra" else {"id", "vec"}
        assert set(source_fields) == expected_source_fields
        for fields in (source_fields, target_fields):
            assert len({f["field_id"] for f in fields.values()}) == len(fields)
        for name in ("id", "vec"):
            assert source_fields[name]["field_id"] == target_fields[name]["field_id"]
            assert source_fields[name]["type"] == target_fields[name]["type"]
        if scenario == "source_extra":
            extra = source_fields["source_extra"]
            assert extra["type"] == DataType.INT64 and extra.get("nullable") is True
            assert not extra.get("is_dynamic", False)
            assert extra["field_id"] not in {f["field_id"] for f in target_fields.values()}

        # Step 2: Freeze row-by-row truth; zero/false/empty arrays are intentional controls.
        rows = [{"id": i, "vec": [(i * DIM + j) / 4096 for j in range(DIM)]} for i in range(128)]
        expected_meta = {row["id"]: {} for row in rows}
        if scenario == "source_extra":
            for row in rows:
                row["source_extra"] = 1000 + row["id"]
        elif scenario == "stored_dynamic":
            expected_meta = {
                i: {
                    "color": "red" if i % 2 == 0 else "blue",
                    "score": i,
                    "enabled": i % 2 != 0,
                    "tags": [] if i % 2 == 0 else ["keep", f"tag_{i}"],
                    "nested": {"ok": i % 3 == 0, "seq": i},
                }
                for i in range(len(rows))
            }
            for row in rows:
                row.update(deepcopy(expected_meta[row["id"]]))
        source_truth = {row["id"]: deepcopy(row) for row in rows}
        target_truth = {pk: {k: v for k, v in row.items() if k != "source_extra"} for pk, row in source_truth.items()}
        assert self.insert(client, source, deepcopy(rows))[0]["insert_count"] == len(rows)
        self.flush(client, source)
        self.load_collection(client, source)
        source_scalars = ("source_extra",) if scenario == "source_extra" else ()
        self._assert_field_id_rows(client, source, source_truth, source_scalars, case_id="SI-FN-11")
        if scenario != "missing_dynamic":
            self._assert_snapshot_dynamic_data(client, source, expected_meta)
        uri = self._default_snapshot_uri(client, source, snapshot, export_prefix, layout, db_name)

        # Step 3: Submit one automatically committed Import for this source/layout.
        url = cf.param_info.param_uri or f"http://{cf.param_info.param_host}:{cf.param_info.param_port}"
        response = self._request_snapshot_import(
            url,
            target,
            uri,
            db_name,
            options={"backup": "true", "source_type": "snapshot", "auto_commit": "true"},
        )
        assert response["code"] == 0, response
        job_id = response["data"]["jobId"]
        assert job_id
        log.info(f"SI-FN-11 scenario={scenario}, layout={layout}, target={target}, job_id={job_id}")
        progress = self._wait_for_import(url, job_id, db_name)
        self._retain_import_resources = False
        assert progress["state"] == "Completed" and progress["importedRows"] == len(rows), progress
        assert self.wait_for_index_ready(client, target, index_name="vec_idx", timeout=120)

        # Step 4: Query all PKs/vectors/count, full dynamic JSON, selected keys and filters; repeat after reload.
        self.load_collection(client, target)
        self._assert_field_id_rows(client, target, target_truth, (), case_id="SI-FN-11")
        self._assert_snapshot_dynamic_data(client, target, expected_meta)
        self.release_collection(client, target)
        assert self.get_load_state(client, target)[0]["state"].name == "NotLoad"
        self.load_collection(client, target)
        assert self.get_load_state(client, target)[0]["state"].name == "Loaded"
        self._assert_field_id_rows(client, target, target_truth, (), case_id="SI-FN-11")
        self._assert_snapshot_dynamic_data(client, target, expected_meta)
        assert self.describe_collection(client, target)[0]["fields"] == target_schema["fields"]

    def _create_dynamic_import_collection(self, client, name, dynamic):
        schema = self.create_schema(client, auto_id=False, enable_dynamic_field=dynamic)[0]
        self.add_field(schema, "id", DataType.INT64, is_primary=True)
        self.add_field(schema, "vec", DataType.FLOAT_VECTOR, dim=DIM)
        indexes = self.prepare_index_params(client)[0]
        indexes.add_index(field_name="vec", index_name="vec_idx", index_type="FLAT", metric_type="L2")
        self.create_collection(
            client,
            name,
            schema=schema,
            index_params=indexes,
            shards_num=1,
            consistency_level="Strong",
            force_teardown=False,
        )

    def _assert_snapshot_dynamic_data(self, client, name, expected_meta):
        # PyMilvus flattens $meta into top-level keys. Request the entire column, not a whitelist.
        projections = [["id", "$meta"]]
        if any(expected_meta.values()):
            projections.append(["id", "color", "score", "enabled", "tags", "nested"])
        for output_fields in projections:
            rows = self.query(
                client,
                name,
                filter="id >= 0",
                output_fields=output_fields,
                limit=len(expected_meta) + 1,
                consistency_level="Strong",
                timeout=30,
            )[0]
            actual = {row["id"]: {k: v for k, v in row.items() if k != "id"} for row in rows}
            assert len(rows) == len(actual) == len(expected_meta)
            assert actual.keys() == expected_meta.keys()
            for pk, truth in expected_meta.items():
                # Python equality alone would accept True == 1; JSON serialization preserves these types.
                assert json.dumps(actual[pk], sort_keys=True, allow_nan=False) == json.dumps(
                    truth, sort_keys=True, allow_nan=False
                ), (pk, output_fields, actual[pk], truth)

        if any(expected_meta.values()):
            filters = [
                (
                    'color == "red" and score >= 64',
                    {pk for pk, v in expected_meta.items() if v["color"] == "red" and v["score"] >= 64},
                ),
                ("enabled == false", {pk for pk, v in expected_meta.items() if v["enabled"] is False}),
                ('nested["ok"] == true', {pk for pk, v in expected_meta.items() if v["nested"]["ok"] is True}),
                ('json_contains(tags, "keep")', {pk for pk, v in expected_meta.items() if "keep" in v["tags"]}),
            ]
        else:
            filters = [('exists $meta["source_extra"]', set())]
        for expression, expected_ids in filters:
            rows = self.query(
                client,
                name,
                filter=expression,
                output_fields=["id"],
                limit=len(expected_meta) + 1,
                consistency_level="Strong",
                timeout=30,
            )[0]
            assert len(rows) == len(expected_ids), (expression, rows, expected_ids)
            assert {row["id"] for row in rows} == expected_ids, (expression, rows, expected_ids)

    @pytest.fixture
    def snapshot_dynamic_resources(self, snapshot_resources, minio_host, minio_bucket):
        client, source, target, snapshot = snapshot_resources
        cfg = get_minio_config(minio_host, minio_bucket)
        store, bucket = new_minio_client(cfg), cfg["bucket"]
        prefix = f"snapshot_import_fn11_{uuid4().hex}/export_a/"
        assert not list(store.list_objects(bucket, prefix=prefix, recursive=True)), prefix
        try:
            yield client, source, target, snapshot, prefix
        finally:
            if self._retain_import_resources:
                log.warning(f"Export/Import may be active; retaining {prefix}")
            else:
                remove_snapshot_export(store, bucket, prefix)

    @pytest.mark.tags(CaseLabel.L1)
    @pytest.mark.parametrize("layout", ["referenced", "self_contained"])
    def test_snapshot_import_schema_rejections(self, snapshot_schema_resources, layout, db_name):
        """
        target: SI-FN-12, reject missing target PK and incompatible scalar decoding
        method: use one legal snapshot for two invalid targets and a compatible control per layout
        expected: specific rejection preserves the sentinel; the control restores all 128 rows after reload
        """
        self._check_snapshot_schema_rejections(
            snapshot_schema_resources, layout, db_name, ("missing_pk", "scalar_type")
        )

    @pytest.mark.tags(CaseLabel.L1)
    @pytest.mark.parametrize("layout", ["referenced", "self_contained"])
    def test_snapshot_import_vector_dimension_rejection(self, snapshot_schema_resources, layout, db_name):
        """
        target: SI-FN-12, reject incompatible vector dimensions
        method: import into a smaller-dimension target and an independent compatible control
        expected: rejection preserves the sentinel; the compatible control restores all rows after reload
        """
        self._check_snapshot_schema_rejections(snapshot_schema_resources, layout, db_name, ("vector_dim",))

    def _check_snapshot_schema_rejections(self, snapshot_schema_resources, layout, db_name, error_kinds):
        client, source, targets, snapshot, export_prefix = snapshot_schema_resources

        # Step 1: The source itself is legal and independently queryable.
        source_fields = self._create_schema_import_collection(client, source, "compatible")
        rows = [
            {"id": i, "vec": [(i * DIM + j) / 4096 for j in range(DIM)], "value": f"not_a_number_{i}"}
            for i in range(128)
        ]
        expected = {r["id"]: deepcopy(r) for r in rows}
        assert self.insert(client, source, deepcopy(rows))[0]["insert_count"] == len(rows)
        self.flush(client, source)
        self.load_collection(client, source)
        self._assert_field_id_rows(client, source, expected, ("value",), case_id="SI-FN-12")
        uri = self._default_snapshot_uri(client, source, snapshot, export_prefix, layout, db_name)
        url = cf.param_info.param_uri or f"http://{cf.param_info.param_host}:{cf.param_info.param_port}"

        for error_kind in error_kinds:
            target = targets[error_kind]
            target_fields = self._create_schema_import_collection(client, target, error_kind)
            self._assert_schema_import_fields(source_fields, target_fields, error_kind)

            # Step 2: A valid existing row, with the target's own type/dimension, must survive rejection.
            sentinel = {
                "id": 10000,
                "vec": [0.5] * (16 if error_kind == "vector_dim" else DIM),
                "value": 777 if error_kind == "scalar_type" else "target_sentinel",
            }
            scalars = ("value",)
            if error_kind == "missing_pk":
                sentinel["source_pk"] = 9000
                scalars = ("source_pk", "value")
            assert self.insert(client, target, [deepcopy(sentinel)])[0]["insert_count"] == 1
            self.flush(client, target)
            self.load_collection(client, target)
            sentinel_truth = {sentinel["id"]: sentinel}
            self._assert_field_id_rows(client, target, sentinel_truth, scalars, case_id="SI-FN-12")
            definitions_before = self._definitions(client, target)

            if error_kind == "vector_dim":
                self._assert_snapshot_import_admission_rejected(
                    url, target, uri, db_name, rf"vector dimension mismatch for field vec .*source {DIM}, target 16"
                )
            else:
                # Step 3: Require the matching schema failure at admission or in an admitted job.
                response = self._request_snapshot_import(
                    url,
                    target,
                    uri,
                    db_name,
                    options={"backup": "true", "source_type": "snapshot", "auto_commit": "true"},
                )
                if response["code"] != 0:
                    assert not self._retain_import_resources, response
                    self._assert_schema_import_error(response.get("message", ""), error_kind)
                    log.info(
                        f"SI-FN-12 scenario={error_kind}, layout={layout}, target={target}, admission_rejected=True"
                    )
                else:
                    job_id = response["data"]["jobId"]
                    assert job_id
                    log.info(f"SI-FN-12 scenario={error_kind}, layout={layout}, target={target}, job_id={job_id}")
                    progress = self._wait_for_import(url, job_id, db_name, expected_state="Failed")
                    self._retain_import_resources = progress["state"] not in ("Completed", "Failed")
                    assert progress["state"] == "Failed", progress
                    self._assert_schema_import_error(progress.get("reason", ""), error_kind)

            # Step 4: Scan the whole target, not just the sentinel PK; repeat after reload.
            self._assert_field_id_rows(client, target, sentinel_truth, scalars, case_id="SI-FN-12")
            self.release_collection(client, target)
            assert self.get_load_state(client, target)[0]["state"].name == "NotLoad"
            self.load_collection(client, target)
            assert self.get_load_state(client, target)[0]["state"].name == "Loaded"
            self._assert_field_id_rows(client, target, sentinel_truth, scalars, case_id="SI-FN-12")
            assert self._definitions(client, target) == definitions_before

        # Step 5: Import the exact same URI into an empty compatible target.
        target = targets["compatible"]
        target_fields = self._create_schema_import_collection(client, target, "compatible")
        self._assert_schema_import_fields(source_fields, target_fields, "compatible")
        response = self._request_snapshot_import(
            url,
            target,
            uri,
            db_name,
            options={"backup": "true", "source_type": "snapshot", "auto_commit": "true"},
        )
        assert response["code"] == 0, response
        job_id = response["data"]["jobId"]
        assert job_id
        log.info(f"SI-FN-12 scenario=compatible, layout={layout}, target={target}, job_id={job_id}")
        progress = self._wait_for_import(url, job_id, db_name)
        self._retain_import_resources = False
        assert progress["state"] == "Completed" and progress["importedRows"] == len(expected), progress
        assert self.wait_for_index_ready(client, target, index_name="vec_idx", timeout=120)
        self.load_collection(client, target)
        self._assert_field_id_rows(client, target, expected, ("value",), case_id="SI-FN-12")
        self.release_collection(client, target)
        assert self.get_load_state(client, target)[0]["state"].name == "NotLoad"
        self.load_collection(client, target)
        assert self.get_load_state(client, target)[0]["state"].name == "Loaded"
        self._assert_field_id_rows(client, target, expected, ("value",), case_id="SI-FN-12")

    @pytest.mark.tags(CaseLabel.L1)
    @pytest.mark.parametrize("layout", ["referenced", "self_contained"])
    @pytest.mark.parametrize(
        "source_limit, last_value",
        [
            pytest.param(6, "abc", id="within_limit"),
            pytest.param(64, "中文a", id="over_limit"),
            pytest.param(64, "abc", id="wider_source_schema"),
        ],
    )
    def test_snapshot_import_varchar_max_length(
        self, snapshot_varchar_resources, layout, source_limit, last_value, db_name
    ):
        """
        target: SI-FN-12, reject a declared source VarChar limit wider than the target limit
        method: import into a compatible max64 control and a max6 target with existing rows
        expected: compatible schemas preserve all rows; wider sources are rejected before job admission
        """
        client, source, target, control, snapshot, export_prefix = snapshot_varchar_resources
        source_fields = self._create_schema_import_collection(client, source, "compatible", max_length=source_limit)
        values = ["a", "abcdef", "中文", last_value]
        assert [len(v.encode("utf-8")) for v in values] == [1, 6, 6, 7 if last_value == "中文a" else 3]
        rows = [
            {"id": i, "value": value, "vec": [(i * DIM + j) / 4096 for j in range(DIM)]}
            for i, value in enumerate(values)
        ]
        truth = {row["id"]: deepcopy(row) for row in rows}
        assert self.insert(client, source, deepcopy(rows))[0]["insert_count"] == len(rows)
        self.flush(client, source)
        self.load_collection(client, source)
        self._assert_field_id_rows(client, source, truth, ("value",), case_id="SI-FN-12")
        uri = self._default_snapshot_uri(client, source, snapshot, export_prefix, layout, db_name)
        url = cf.param_info.param_uri or f"http://{cf.param_info.param_host}:{cf.param_info.param_port}"

        # Run the same-URI positive control first, so a rejection cannot be blamed on a broken snapshot.
        for name, max_length in ((control, 64), (target, 6)):
            fields = self._create_schema_import_collection(client, name, "compatible", max_length=max_length)
            self._assert_schema_import_fields(source_fields, fields, "compatible")
            assert int(source_fields["value"]["params"]["max_length"]) == source_limit
            assert int(fields["value"]["params"]["max_length"]) == max_length
            sentinel = {"id": 10000, "value": "keep", "vec": [0.5] * DIM}
            assert self.insert(client, name, [deepcopy(sentinel)])[0]["insert_count"] == 1
            self.flush(client, name)
            self.load_collection(client, name)
            self._assert_field_id_rows(client, name, {10000: sentinel}, ("value",), case_id="SI-FN-12")
            definitions_before = self._definitions(client, name)
            if source_limit > max_length:
                self._assert_snapshot_import_admission_rejected(
                    url,
                    name,
                    uri,
                    db_name,
                    rf"source max_length exceeds target for field value .*source {source_limit}, target {max_length}",
                )
                expected = {10000: sentinel}
            else:
                response = self._request_snapshot_import(
                    url,
                    name,
                    uri,
                    db_name,
                    options={"backup": "true", "source_type": "snapshot", "auto_commit": "true"},
                )
                assert response["code"] == 0, response
                job_id = response["data"]["jobId"]
                assert job_id
                progress = self._wait_for_import(url, job_id, db_name)
                self._retain_import_resources = False
                assert progress["state"] == "Completed" and progress["importedRows"] == len(rows), progress
                expected = {**truth, 10000: sentinel}
                assert self.wait_for_index_ready(client, name, index_name="vec_idx", timeout=120)
            self._assert_field_id_rows(client, name, expected, ("value",), case_id="SI-FN-12")
            self.release_collection(client, name)
            assert self.get_load_state(client, name)[0]["state"].name == "NotLoad"
            self.load_collection(client, name)
            assert self.get_load_state(client, name)[0]["state"].name == "Loaded"
            self._assert_field_id_rows(client, name, expected, ("value",), case_id="SI-FN-12")
            assert self._definitions(client, name) == definitions_before

    @pytest.fixture
    def snapshot_varchar_resources(self, snapshot_resources, minio_host, minio_bucket):
        client, source, target, snapshot = snapshot_resources
        control = f"{target}_length_control"
        cfg = get_minio_config(minio_host, minio_bucket)
        store, bucket = new_minio_client(cfg), cfg["bucket"]
        prefix = f"snapshot_import_fn12_{uuid4().hex}/export_a/"
        assert not list(store.list_objects(bucket, prefix=prefix, recursive=True)), prefix
        try:
            yield client, source, target, control, snapshot, prefix
        finally:
            if self._retain_import_resources:
                log.warning(f"Export/Import may be active; retaining {control}, {prefix}")
            else:
                remove_snapshot_export(store, bucket, prefix)
                if self.has_collection(client, control)[0]:
                    self.drop_collection(client, control)
                    assert not self.has_collection(client, control)[0]

    def _create_schema_import_collection(self, client, name, role, max_length=64):
        schema = self.create_schema(client, auto_id=False, enable_dynamic_field=False)[0]
        if role == "missing_pk":
            self.add_field(schema, "source_pk", DataType.INT64)
        else:
            self.add_field(schema, "id", DataType.INT64, is_primary=True)
        self.add_field(schema, "vec", DataType.FLOAT_VECTOR, dim=16 if role == "vector_dim" else DIM)
        if role == "scalar_type":
            self.add_field(schema, "value", DataType.INT64)
        else:
            self.add_field(schema, "value", DataType.VARCHAR, max_length=max_length)
        if role == "missing_pk":
            self.add_field(schema, "id", DataType.INT64, is_primary=True)
        indexes = self.prepare_index_params(client)[0]
        indexes.add_index(field_name="vec", index_name="vec_idx", index_type="FLAT", metric_type="L2")
        self.create_collection(
            client,
            name,
            schema=schema,
            index_params=indexes,
            shards_num=1,
            consistency_level="Strong",
            force_teardown=False,
        )
        described = self.describe_collection(client, name)[0]
        assert not described["enable_dynamic_field"] and not described["auto_id"]
        return {field["name"]: field for field in described["fields"]}

    @staticmethod
    def _assert_schema_import_fields(source, target, role):
        assert set(source) == {"id", "vec", "value"}
        assert source["id"]["type"] == DataType.INT64 and source["id"]["is_primary"]
        assert source["vec"]["type"] == DataType.FLOAT_VECTOR and int(source["vec"]["params"]["dim"]) == DIM
        assert source["value"]["type"] == DataType.VARCHAR
        assert target["id"]["type"] == DataType.INT64 and target["id"]["is_primary"]
        assert not target["id"].get("nullable", False) and "default_value" not in target["id"]
        for fields in (source, target):
            assert len({f["field_id"] for f in fields.values()}) == len(fields)
        if role == "missing_pk":
            assert set(target) == {"source_pk", "vec", "value", "id"}
            assert target["id"]["field_id"] not in {f["field_id"] for f in source.values()}
            assert target["source_pk"]["field_id"] == source["id"]["field_id"]
            assert target["source_pk"]["type"] == source["id"]["type"]
        else:
            assert set(target) == set(source)
            assert target["id"]["field_id"] == source["id"]["field_id"]
        for name in ("vec", "value"):
            assert target[name]["field_id"] == source[name]["field_id"]
            if name != "value" or role != "scalar_type":
                assert target[name]["type"] == source[name]["type"]
        assert target["vec"]["type"] == DataType.FLOAT_VECTOR
        assert int(target["vec"]["params"]["dim"]) == (16 if role == "vector_dim" else DIM)
        assert target["value"]["type"] == (DataType.INT64 if role == "scalar_type" else DataType.VARCHAR)
        assert not target["value"].get("nullable", False) and "default_value" not in target["value"]

    @staticmethod
    def _assert_schema_import_error(reason, error_kind):
        assert isinstance(reason, str) and reason, "Missing schema rejection reason"
        text = reason.lower()
        if error_kind == "missing_pk":
            assert "no binlog for field:id" in text, reason
        else:
            assert error_kind == "scalar_type"
            reader_error = "expected *array.int64" in text and any(
                token in text for token in ("got *array.string", "got *array.largestring")
            )
            schema_error = (
                "int64" in text
                and any(token in text for token in ("string", "utf8", "varchar", "not_a_number_"))
                and any(token in text for token in ("mismatch", "expected", "invalid", "parse"))
            )
            vortex_error = (
                re.search(
                    r"\bno castkernel to cast canonical array vortex\.varbinview from utf8 to i64\b",
                    text,
                )
                is not None
            )
            arrow_buffer_error = (
                re.search(r"\bexpected 2 buffers for imported type int64, arrowarray has 3\b", text) is not None
            )
            assert reader_error or schema_error or vortex_error or arrow_buffer_error, reason
        log.info(f"SI-FN-12 expected schema rejection scenario={error_kind}, reason={reason}")

    @pytest.fixture
    def snapshot_schema_resources(self, snapshot_resources, minio_host, minio_bucket):
        client, source, target, snapshot = snapshot_resources
        targets = {kind: f"{target}_{kind}" for kind in ("missing_pk", "vector_dim", "scalar_type")}
        targets["compatible"] = target
        cfg = get_minio_config(minio_host, minio_bucket)
        store, bucket = new_minio_client(cfg), cfg["bucket"]
        prefix = f"snapshot_import_fn12_{uuid4().hex}/export_a/"
        assert not list(store.list_objects(bucket, prefix=prefix, recursive=True)), prefix
        try:
            yield client, source, targets, snapshot, prefix
        finally:
            if self._retain_import_resources:
                log.warning(f"Export/Import may be active; retaining {list(targets.values())}, {prefix}")
            else:
                remove_snapshot_export(store, bucket, prefix)
                for kind in ("missing_pk", "vector_dim", "scalar_type"):
                    name = targets[kind]
                    if self.has_collection(client, name)[0]:
                        self.drop_collection(client, name)
                        assert not self.has_collection(client, name)[0]

    @pytest.mark.tags(CaseLabel.L2)
    @pytest.mark.parametrize("pk_type", [DataType.INT64, DataType.VARCHAR], ids=["int64", "varchar"])
    @pytest.mark.parametrize(
        "source_auto_id,target_auto_id",
        [
            pytest.param(False, False, id="manual_to_manual"),
            pytest.param(False, True, id="manual_to_auto"),
            pytest.param(True, False, id="auto_to_manual"),
            pytest.param(True, True, id="auto_to_auto"),
        ],
    )
    @pytest.mark.parametrize("layout", ["referenced", "self_contained"])
    def test_snapshot_import_preserves_pks_with_auto_id(
        self, snapshot_auto_id_resources, pk_type, source_auto_id, target_auto_id, layout, db_name
    ):
        """
        target: SI-FN-13, backup Import preserves source PKs across source/target AutoID settings
        method: import 128 rows; compare all PK/payload/vector values; insert one row normally and reload
        expected: original PKs stay unchanged; the new row follows target AutoID and never overwrites them
        """
        client, source, target, snapshot, export_prefix = snapshot_auto_id_resources

        # Step 1: AutoID is the only schema difference; verify actual flags and physical FieldIDs.
        for name, auto_id in ((source, source_auto_id), (target, target_auto_id)):
            self._create_collection(client, name, "vec_idx", pk_type=pk_type, auto_id=auto_id, shards_num=1)
            described = self.describe_collection(client, name)[0]
            assert described["auto_id"] == auto_id and not described["enable_dynamic_field"]
        source_fields = {f["name"]: f for f in self.describe_collection(client, source)[0]["fields"]}
        target_fields = {f["name"]: f for f in self.describe_collection(client, target)[0]["fields"]}
        assert set(source_fields) == set(target_fields) == set(FIELDS)
        assert source_fields["id"]["type"] == target_fields["id"]["type"] == pk_type
        assert source_fields["id"]["is_primary"] and target_fields["id"]["is_primary"]
        for field in FIELDS:
            for key in ("field_id", "type", "params"):
                assert source_fields[field][key] == target_fields[field][key], (field, key)
        definitions_before = self._definitions(client, target)

        # Step 2: Bind each returned PK to its original row; do not assume generated IDs are consecutive.
        if pk_type == DataType.INT64:
            manual_ids = [-(2**63), -1, 0, *range(1, 125), 2**63 - 1]
        else:
            manual_ids = ["0007", "7", "主键_中文", "x" * 64] + [f"pk_{i:03d}" for i in range(124)]
        rows = [
            {
                "source_uid": f"source_{i:03d}",
                "score": i * 10,
                "flag": i % 2 == 0,
                "tag": f"tag_{i}",
                "vec": [(i * DIM + j) / 4096 for j in range(DIM)],
            }
            for i in range(128)
        ]
        if not source_auto_id:
            for row, pk in zip(rows, manual_ids):
                row["id"] = pk
        inserted = self.insert(client, source, deepcopy(rows))[0]
        source_ids = inserted["ids"]
        assert inserted["insert_count"] == len(source_ids) == len(set(source_ids)) == len(rows)
        expected_pk_type = int if pk_type == DataType.INT64 else str
        assert all(type(pk) is expected_pk_type for pk in source_ids)
        if not source_auto_id:
            assert source_ids == manual_ids
        expected = {pk: {**deepcopy(row), "id": pk} for pk, row in zip(source_ids, rows)}
        self.flush(client, source)
        self.load_collection(client, source)
        self._assert_rows(client, source, expected, filter_expr="")
        uri = self._default_snapshot_uri(client, source, snapshot, export_prefix, layout, db_name)

        # Step 3: Backup Import must retain PKs, including when the target has AutoID enabled.
        url = cf.param_info.param_uri or f"http://{cf.param_info.param_host}:{cf.param_info.param_port}"
        response = self._request_snapshot_import(
            url,
            target,
            uri,
            db_name,
            options={"backup": "true", "source_type": "snapshot", "auto_commit": "true"},
        )
        assert response["code"] == 0, response
        job_id = response["data"]["jobId"]
        assert job_id
        log.info(
            f"SI-FN-13 layout={layout}, pk_type={pk_type.name}, source_auto_id={source_auto_id}, "
            f"target_auto_id={target_auto_id}, target={target}, job_id={job_id}"
        )
        progress = self._wait_for_import(url, job_id, db_name)
        self._retain_import_resources = progress["state"] not in ("Completed", "Failed")
        assert progress["state"] == "Completed" and progress["importedRows"] == len(expected), progress
        assert self.wait_for_index_ready(client, target, index_name="vec_idx", timeout=120)
        self.load_collection(client, target)
        self._assert_rows(client, target, expected, filter_expr="")

        # Step 4: A normal insert still follows the target's own AutoID setting.
        new_row = {
            "source_uid": "target_new",
            "score": 9999,
            "flag": False,
            "tag": "after_import",
            "vec": [0.75 + j / 4096 for j in range(DIM)],
        }
        if not target_auto_id:
            new_pk = 1000 if pk_type == DataType.INT64 else "target_new"
            while new_pk in expected:
                new_pk = new_pk + 1 if pk_type == DataType.INT64 else new_pk + "_"
            new_row["id"] = new_pk
        inserted = self.insert(client, target, [deepcopy(new_row)])[0]
        assert inserted["insert_count"] == len(inserted["ids"]) == 1
        new_pk = inserted["ids"][0]
        assert type(new_pk) is expected_pk_type and new_pk not in expected
        if not target_auto_id:
            assert new_pk == new_row["id"]
        new_row["id"] = new_pk
        expected_after = {**expected, new_pk: new_row}
        self._assert_rows(client, target, expected_after, filter_expr="")

        # Step 5: Persist/reload, then recheck all 129 rows and the target definition.
        self.flush(client, target)
        self.release_collection(client, target)
        assert self.get_load_state(client, target)[0]["state"].name == "NotLoad"
        self.load_collection(client, target)
        assert self.get_load_state(client, target)[0]["state"].name == "Loaded"
        self._assert_rows(client, target, expected_after, filter_expr="")
        assert self._definitions(client, target) == definitions_before

    @pytest.mark.tags(CaseLabel.L2)
    @pytest.mark.parametrize("family,input_type", FUNCTION_CASES, ids=FUNCTION_CASE_IDS)
    def test_snapshot_import_preserves_function_outputs(
        self,
        snapshot_resources,
        tei_endpoint,
        family,
        input_type,
        db_name,
    ):
        """
        target: SI-FN-14, preserve MinHash or embedding outputs and their PK association
        method: 1. Insert/Referenced snapshot 32 source rows; 2. Import and compare outputs; 3. search and reload
        expected: Completed/32 rows; exact outputs by PK; both identical MinHash documents score 1 after reload
        """
        client, source, target, snapshot = snapshot_resources
        source_fields = self._create_function_collection(client, source, family, input_type, tei_endpoint)
        target_fields = self._create_function_collection(client, target, family, input_type, tei_endpoint)
        assert source_fields == target_fields
        rows = function_rows()
        if family == "minhash":
            rows[0]["doc"] = "cedar granite lantern quartz meadow copper valley spruce"
            rows[1]["doc"] = rows[0]["doc"]
        self.insert(client, source, deepcopy(rows))
        self.flush(client, source)
        self.load_collection(client, source)
        self._assert_function_payload(client, source, rows)
        self.create_snapshot(client, snapshot, source, db_name=db_name)
        uri = self.describe_snapshot(client, snapshot, source, db_name=db_name)[0].s3_location
        expected_outputs = self._read_function_outputs(client, source, family)
        assert set(expected_outputs) == {row["id"] for row in rows}
        if family == "minhash":
            signature = expected_outputs[rows[0]["id"]]
            exact_matches = {pk for pk, output in expected_outputs.items() if output == signature}
            assert exact_matches == {rows[0]["id"], rows[1]["id"]}, exact_matches
        definitions = self._definitions(client, target)

        # Compare against frozen source outputs rather than another model inference.
        progress = self._import_function_snapshot(target, uri, db_name)
        assert progress["state"] == "Completed" and progress["importedRows"] == len(rows), progress
        self.load_collection(client, target)
        for reload in (False, True):
            if reload:
                self.release_collection(client, target)
                self.load_collection(client, target)
            self._assert_function_payload(client, target, rows)
            actual_outputs = self._read_function_outputs(client, target, family)
            assert actual_outputs == expected_outputs
            self._assert_function_search(client, target, family, rows, expected_outputs)
        self._assert_function_search(client, source, family, rows, expected_outputs)
        assert self._definitions(client, target) == definitions

    @pytest.mark.tags(CaseLabel.L2)
    @pytest.mark.parametrize("family,input_type", FUNCTION_CASES, ids=FUNCTION_CASE_IDS)
    def test_snapshot_import_rejects_missing_function_output(
        self,
        snapshot_resources,
        tei_endpoint,
        family,
        input_type,
        db_name,
    ):
        """
        target: SI-FN-14, reject a snapshot missing the target's required function output
        method: 1. Referenced snapshot of input-only source; 2. Import into function target with sentinel; 3. reload
        expected: Failed with missing-output reason; no input-based regeneration; only the unchanged sentinel visible
        """
        client, source, target, snapshot = snapshot_resources
        source_fields = self._create_function_collection(
            client, source, family, input_type, tei_endpoint, with_output=False
        )
        target_fields = self._create_function_collection(client, target, family, input_type, tei_endpoint)
        assert {name: target_fields[name] for name in source_fields} == source_fields
        assert target_fields["output"]["field_id"] not in {field["field_id"] for field in source_fields.values()}
        rows, sentinel = function_rows(), function_rows([-1])
        self.insert(client, source, rows)
        self.flush(client, source)
        self.insert(client, target, deepcopy(sentinel))
        self.flush(client, target)
        self.load_collection(client, target)
        self._assert_function_payload(client, target, sentinel)
        sentinel_output = self._read_function_outputs(client, target, family)
        assert set(sentinel_output) == {-1}
        self.create_snapshot(client, snapshot, source, db_name=db_name)
        uri = self.describe_snapshot(client, snapshot, source, db_name=db_name)[0].s3_location
        definitions = self._definitions(client, target)

        progress = self._import_function_snapshot(target, uri, db_name)
        assert progress["state"] == "Failed", progress
        assert "no binlog for field:output" in progress.get("reason", "").lower(), progress
        for reload in (False, True):
            if reload:
                self.release_collection(client, target)
                self.load_collection(client, target)
            self._assert_function_payload(client, target, sentinel)
            assert self._read_function_outputs(client, target, family) == sentinel_output
        assert self._definitions(client, target) == definitions

    @pytest.mark.tags(CaseLabel.L2)
    @pytest.mark.parametrize("scenario", ["plain", "l0", "mapping"])
    def test_snapshot_import_external_bucket(self, snapshot_external_resources, scenario, db_name):
        """
        target: SI-FN-16, external source credentials affect reads while writes remain in target storage
        method: 1. export 128 rows across buckets 2. Import with a read-only identity 3. query/search/reload
        expected: 128/96/128 exact rows, active L0 and mapping preserved; source unchanged; target-owned output
        """
        client, source, target, snapshot, external, target_bucket, target_snapshot = snapshot_external_resources
        store = external.store
        url = cf.param_info.param_uri or f"http://{cf.param_info.param_host}:{cf.param_info.param_port}"
        api_key = cf.param_info.param_token

        # Step 1: Prepare the target and freeze the source truth independently of Import.
        self._create_collection(client, target, "dst_vec_idx", shards_num=2)
        if scenario == "mapping":
            for partition in ("X", "Y"):
                self.create_partition(client, target, partition)
        rows = [
            {
                "id": pk,
                "source_uid": f"external_{pk}",
                "score": pk * 10,
                "flag": pk % 2 == 0,
                "tag": ("A" if pk < 64 else "B") if scenario == "mapping" else "external",
                "vec": [(pk * DIM + j) / 4096 for j in range(DIM)],
            }
            for pk in range(128)
        ]
        deleted = set(range(32)) if scenario == "l0" else set()
        if deleted:
            uri, _ = self._capture_snapshot_with_l0(
                client,
                source,
                target,
                snapshot,
                store,
                target_bucket,
                db_name,
                rows,
                deleted,
                case_id="SI-FN-16",
                target_shards=2,
            )
        else:
            self._create_collection(client, source, "src_vec_idx", shards_num=1)
            assert (
                self.describe_collection(client, source)[0]["fields"]
                == self.describe_collection(client, target)[0]["fields"]
            )
            if scenario == "mapping":
                for partition, partition_rows in (("A", rows[:64]), ("B", rows[64:])):
                    self.create_partition(client, source, partition)
                    self.insert(client, source, deepcopy(partition_rows), partition_name=partition)
            else:
                self.insert(client, source, deepcopy(rows))
            self.flush(client, source)
            uri, _, segments, _, captured_deletes = self._capture_snapshot_input(
                client, source, snapshot, store, target_bucket, db_name
            )
            assert sum(s["num_of_rows"] for s in segments if s["segment_level"] != 1) == len(rows)
            assert not captured_deletes
        expected = {row["id"]: deepcopy(row) for row in rows if row["id"] not in deleted}
        self.load_collection(client, source)
        self._assert_rows(client, source, expected)
        self.load_collection(client, target)
        definitions = self._definitions(client, target)

        # Step 2: Export the captured input to the test's other bucket.
        export_uri = foreign_export_uri(uri, external.bucket, external.prefix)
        self._retain_import_resources = True
        submit, export_id, self._retain_import_resources = export_snapshot(
            url, source, snapshot, export_uri, db_name, api_key, external_spec=external.write_spec
        )
        assert export_id, submit
        exported = wait_for_snapshot_export(url, export_id, db_name, api_key)
        self._retain_import_resources = False
        assert submit["code"] == 0, submit
        assert exported["state"] == "ExportSnapshotCompleted" and int(exported["totalBytes"]) > 0, exported
        uri = exported["snapshotMetadataURI"]
        metadata, segments, _, captured_deletes = read_snapshot_inventory(
            store, external.bucket, uri, layout="self_contained"
        )
        assert sum(s["num_of_rows"] for s in segments if s["segment_level"] != 1) == 128
        assert captured_deletes == deleted, (captured_deletes, deleted)
        fingerprints = bundle_fingerprints(store, external.bucket, external.prefix)
        put_target_bucket_decoys(store, target_bucket, external.prefix, fingerprints)
        assert_source_readonly(external, target_bucket, fingerprints)

        # Step 3: Only this request's source reader receives the read-only credentials.
        options = {
            "backup": "true",
            "source_type": "snapshot",
            "auto_commit": "true",
            "external_spec": external.read_spec,
        }
        if scenario == "mapping":
            mapping = {"_default": "_default", "A": "Y", "B": "X"}
            assert set(mapping) == set(metadata["collection"]["partitions"])
            options["partition_mapping"] = json.dumps(mapping)
        if scenario == "plain":
            invalid_spec = json.loads(external.read_spec)
            invalid_spec["extfs"]["access_key_value"] = f"invalid-{uuid4().hex}"
            rejected = self._request_snapshot_import(
                url,
                target,
                uri,
                db_name,
                options={**options, "external_spec": json.dumps(invalid_spec)},
            )
            assert_external_credentials_rejected(rejected)
            assert not self._retain_import_resources, "Source credential rejection did not resolve submission"
            self._assert_rows(client, target, {})
        response = self._request_snapshot_import(
            url,
            target,
            uri,
            db_name,
            options=options,
        )
        assert response["code"] == 0, response
        job_id = response["data"]["jobId"]
        assert job_id
        log.info(
            f"SI-FN-16 scenario={scenario}, target={target}, source_bucket={external.bucket}, job_id={job_id}, uri={uri}"
        )
        progress = self._wait_for_import(url, job_id, db_name)
        self._retain_import_resources = False
        assert progress["state"] == "Completed" and progress["importedRows"] == len(expected), progress

        # Step 4: Exact values, count, mapped partition membership and top-k before/after reload.
        assert self.wait_for_index_ready(client, target, index_name="dst_vec_idx", timeout=120)
        queries = [expected[pk]["vec"] for pk in (min(expected), 63, 127)]
        for reload in (False, True):
            if reload:
                self.release_collection(client, target)
                self.load_collection(client, target)
            self._assert_rows(client, target, expected)
            if scenario == "mapping":
                for partition, tag in (("X", "B"), ("Y", "A"), ("_default", None)):
                    truth = {pk: row for pk, row in expected.items() if row["tag"] == tag}
                    self._assert_rows(client, target, truth, partition_names=[partition])
            hits = self.search(
                client,
                target,
                data=queries,
                anns_field="vec",
                limit=5,
                output_fields=["source_uid"],
                search_params={"metric_type": "L2"},
                consistency_level="Strong",
            )[0]
            assert_external_snapshot_search(hits, queries, expected)
        assert self._definitions(client, target) == definitions

        # Step 5: Source is unchanged; exact target manifests/data exist in instance-owned storage.
        assert bundle_fingerprints(store, external.bucket, external.prefix) == fingerprints
        self.create_snapshot(client, target_snapshot, target, db_name=db_name, compaction_protection_seconds=3600)
        target_uri = self.describe_snapshot(client, target_snapshot, target, db_name=db_name)[0].s3_location
        target_id = self.describe_collection(client, target)[0]["collection_id"]
        assert_target_snapshot_storage(store, target_bucket, target_uri, target_id, len(expected))

    @pytest.fixture
    def snapshot_external_resources(self, snapshot_resources, minio_host, minio_bucket, tmp_path, db_name):
        client, source, target, snapshot = snapshot_resources
        target_snapshot = f"{snapshot}_target"
        cfg = get_minio_config(minio_host, minio_bucket)
        with external_snapshot_bucket(cfg, tmp_path, lambda: self._retain_import_resources) as external:
            assert not list(external.store.list_objects(cfg["bucket"], prefix=external.prefix, recursive=True))
            try:
                yield client, source, target, snapshot, external, cfg["bucket"], target_snapshot
            finally:
                if not self._retain_import_resources:
                    remove_snapshot_export(external.store, cfg["bucket"], external.prefix)
                    if self.has_collection(client, target)[0]:
                        if target_snapshot in self.list_snapshots(client, target, db_name=db_name)[0]:
                            self.drop_snapshot(client, target_snapshot, target, db_name=db_name)

    @pytest.mark.tags(CaseLabel.L1)
    def test_snapshot_import_v3_owned_data_and_indexes(self, snapshot_ownership_resources, db_name):
        """
        target: SI-FN-17 V3, rewritten data/LOB/index ownership and target definitions survive deleting the bundle
        method: 1. export indexed TEXT source 2. Import to preindexed/unindexed targets 3. delete bundle; reload
        expected: two Completed/4096 jobs; target IVF_FLAT/HNSW and mmap retained; target-owned artifacts and exact values
        """
        client, source, targets, snapshot, store, bucket, prefix, capture = snapshot_ownership_resources
        settings = ownership_runtime_config()
        minimum, threshold = settings["index_min_segment_rows"], settings["text_inline_threshold"]
        rows = ownership_rows(threshold)
        url = cf.param_info.param_uri or f"http://{cf.param_info.param_host}:{cf.param_info.param_port}"
        api_key = cf.param_info.param_token

        # Step 1: Prebuild an incompatible target index and leave the other target unindexed.
        source_index = ("source_hnsw", "HNSW", {"M": 8, "efConstruction": 64})
        target_indexes = {
            "preindexed": ("target_ivf", "IVF_FLAT", {"nlist": 16}),
            "unindexed": ("target_hnsw", "HNSW", {"M": 16, "efConstruction": 128}),
        }
        fields = self._create_owned_snapshot_collection(client, source, mmap=False)
        self._create_owned_index(client, source, *source_index)
        initial = {}
        for scenario, target in targets.items():
            assert self._create_owned_snapshot_collection(client, target, mmap=True) == fields
            if scenario == "preindexed":
                self._create_owned_index(client, target, *target_indexes[scenario])
            initial[target] = self._definitions(client, target)
            assert str(initial[target]["collection"]["properties"]["mmap.enabled"]).lower() == "true"
            if scenario == "preindexed":
                assert_owned_index_definition(initial[target], *target_indexes[scenario], mmap=True)
            else:
                assert initial[target]["indexes"] == {}
        for start in range(0, len(rows), 128):
            batch = rows[start : start + 128]
            assert self.insert(client, source, batch)[0]["insert_count"] == len(batch)
        self.flush(client, source)
        assert self.wait_for_index_ready(client, source, "source_hnsw", timeout=300)
        self.load_collection(client, source)
        self._assert_owned_snapshot_rows(client, source, rows)
        source_definitions = self._definitions(client, source)
        assert set(source_definitions["indexes"]) == {source_index[0]}
        assert_owned_index_definition(source_definitions, *source_index, mmap=False)

        # Step 2: Capture real source data/LOB/HNSW evidence, then export exactly one private bundle.
        source_uri, source_evidence = capture(source, snapshot, *source_index, minimum_rows=minimum)
        source_lobs = inspect_snapshot_lob_inventory(store, bucket, source_uri, fields)
        log.info(f"SI-FN-17 source registered LOB objects={source_lobs}")
        source_files = [
            key
            for kind in ("metadata_files", "data_files", "lob_files", "index_files", "pk_index_files")
            for key in source_evidence[kind]
        ]
        source_fingerprints = snapshot_file_fingerprints(store, bucket, source_files)
        self._retain_import_resources = True
        submit, export_id, self._retain_import_resources = export_snapshot(
            url, source, snapshot, prefix, db_name, api_key
        )
        assert export_id, submit
        exported = wait_for_snapshot_export(url, export_id, db_name, api_key, timeout=600)
        self._retain_import_resources = False
        assert submit["code"] == 0, submit
        assert exported["state"] == "ExportSnapshotCompleted" and int(exported["totalBytes"]) > 0, exported
        uri = exported["snapshotMetadataURI"]
        inspect_snapshot_ownership(
            store,
            bucket,
            uri,
            source_definitions["collection"]["collection_id"],
            fields["vec"]["field_id"],
            *source_index,
            minimum_rows=minimum,
            layout="self_contained",
        )
        bundle = owned_bundle_fingerprints(store, bucket, prefix)

        # Step 3: Same immutable snapshot, exactly two Imports; never load the unindexed target yet.
        final_definitions, target_evidence = {}, {}
        for scenario, target in targets.items():
            response = self._request_snapshot_import(
                url,
                target,
                uri,
                db_name,
                options={"backup": "true", "source_type": "snapshot", "auto_commit": "true"},
            )
            assert response["code"] == 0, response
            job_id = response["data"]["jobId"]
            assert job_id
            log.info(f"SI-FN-17 scenario={scenario}, target={target}, job_id={job_id}, uri={uri}")
            progress = self._wait_for_import(url, job_id, db_name)
            self._retain_import_resources = progress["state"] not in ("Completed", "Failed")
            assert progress["state"] == "Completed" and progress["importedRows"] == len(rows), progress
            assert self._definitions(client, target) == initial[target]
            if scenario == "unindexed":
                assert self.list_indexes(client, target)[0] == []
                self._create_owned_index(client, target, *target_indexes[scenario])
            assert self.wait_for_index_ready(client, target, target_indexes[scenario][0], timeout=300)
            final_definitions[target] = self._definitions(client, target)
            assert final_definitions[target]["collection"] == initial[target]["collection"]
            assert final_definitions[target]["partitions"] == initial[target]["partitions"]
            assert_owned_index_definition(final_definitions[target], *target_indexes[scenario], mmap=True)
            self.load_collection(client, target)
            self._assert_owned_snapshot_rows(client, target, rows)
            target_uri, evidence = capture(
                target, snapshot + "_" + scenario, *target_indexes[scenario], minimum_rows=minimum
            )
            self._assert_owned_snapshot_search(client, target, rows, target_indexes[scenario], evidence)
            if settings["require_pk_manifest"]:
                # The initial snapshot may predate asynchronous system indexing.
                # Re-capture the same segments once the strict DC gate has passed.
                previous = evidence
                target_uri, evidence = capture(
                    target,
                    snapshot + "_" + scenario + "_pk",
                    *target_indexes[scenario],
                    minimum_rows=minimum,
                    require_pk_manifest=True,
                )
                for key in ("segment_rows", "segment_layout", "index_id", "data_files", "lob_files", "index_files"):
                    assert previous[key] == evidence[key], key
            # The vector inventory is mandatory. Catalog-backed system indexes
            # can legitimately have no files in a packed manifest.
            evidence["index_fingerprints"] = snapshot_file_fingerprints(
                store, bucket, evidence["index_files"] + evidence["pk_index_files"]
            )
            target_evidence[target] = evidence
            if scenario == "preindexed":
                source_index_files = {source_fingerprints[key] for key in source_evidence["index_files"]}
                target_index_files = {evidence["index_fingerprints"][key] for key in evidence["index_files"]}
                assert target_index_files - source_index_files, (
                    "Every target IVF_FLAT index file matches a source HNSW file"
                )
            target_lobs = inspect_snapshot_lob_inventory(store, bucket, target_uri, fields)
            log.info(f"SI-FN-17 {scenario} registered LOB objects={target_lobs}")
            assert set(evidence["segment_ids"]).isdisjoint(source_evidence["segment_ids"])
            for kind in ("data_files", "lob_files", "index_files", "pk_index_files"):
                assert set(evidence[kind]).isdisjoint(source_evidence[kind])
                assert set(evidence[kind]).isdisjoint(bundle)
        first, second = target_evidence.values()
        for kind in ("data_files", "lob_files", "index_files", "pk_index_files"):
            assert set(first[kind]).isdisjoint(second[kind])

        # Step 4: Both Imports are terminal; delete ONLY the verified private export copy.
        assert not self._retain_import_resources
        assert owned_bundle_fingerprints(store, bucket, prefix) == bundle
        remove_snapshot_export(store, bucket, prefix)
        assert not list(store.list_objects(bucket, prefix=prefix, recursive=True))

        # Step 5: Reload without that bundle and repeat complete values/search/definition checks.
        for scenario, target in targets.items():
            self.release_collection(client, target)
            assert self.get_load_state(client, target)[0]["state"].name == "NotLoad"
            self.load_collection(client, target)
            assert self.get_load_state(client, target)[0]["state"].name == "Loaded"
            evidence = target_evidence[target]
            self._assert_owned_snapshot_search(client, target, rows, target_indexes[scenario], evidence, reloaded=True)
            if settings["require_pk_manifest"] or evidence["pk_builds"]:
                # Old objects can survive a rebuild. Inspect a new target snapshot
                # before comparing the bytes referenced by the current manifest.
                _, current = capture(
                    target,
                    snapshot + "_" + scenario + "_reload",
                    *target_indexes[scenario],
                    minimum_rows=minimum,
                    require_pk_manifest=settings["require_pk_manifest"],
                    retry_missing=False,
                )
                assert_owned_reload(evidence, current)
            self._assert_owned_snapshot_rows(client, target, rows)
            assert (
                snapshot_file_fingerprints(store, bucket, evidence["index_files"] + evidence["pk_index_files"])
                == evidence["index_fingerprints"]
            )
            assert self._definitions(client, target) == final_definitions[target]
            assert set(final_definitions[target]["indexes"]) == {target_indexes[scenario][0]}
            probes = [0, 2, 3, len(rows) - 1]
            result = client.query(
                target,
                filter=f"id in {probes + [-1, len(rows)]}",
                output_fields=["id", "marker", "vec"],
                consistency_level="Strong",
            )
            assert sorted(row["id"] for row in result) == probes
            for row in result:
                truth = rows[row["id"]]
                assert row["marker"] == truth["marker"]
                np.testing.assert_array_equal(row["vec"], truth["vec"])
        assert self._definitions(client, source) == source_definitions
        assert snapshot_file_fingerprints(store, bucket, source_files) == source_fingerprints
        self.release_collection(client, source)
        self.load_collection(client, source)
        self._assert_owned_snapshot_rows(client, source, rows)

    @pytest.mark.tags(CaseLabel.L1)
    @pytest.mark.parametrize("source_case", ["normal", "all_deleted"])
    @pytest.mark.parametrize("action", ["auto", "commit", "abort"])
    def test_snapshot_import_commit_abort_and_zero_rows(
        self, snapshot_lifecycle_resources, source_case, action, minio_host, minio_bucket, db_name
    ):
        """
        target: SI-FN-18, commit/abort normal and fully deleted Referenced snapshots into a nonempty target
        method: write to the target and reload while a normal import is Uncommitted, then commit or abort and reload
        expected: target writes survive either outcome and reload; only committed snapshot rows become visible
        """
        client, source, target, snapshot, next_source, next_snapshot = snapshot_lifecycle_resources
        url = cf.param_info.param_uri or f"http://{cf.param_info.param_host}:{cf.param_info.param_port}"
        store = new_minio_client(get_minio_config(minio_host, minio_bucket))
        rows = self._snapshot_lifecycle_rows(range(128), "src")
        source_expected = {row["id"]: deepcopy(row) for row in rows}
        sentinel = self._snapshot_lifecycle_rows([10000], "sentinel")[0]
        expected = {sentinel["id"]: deepcopy(sentinel)}

        # Step 1: Seed the target before any source deletes, then capture the source.
        self._create_collection(client, target, "dst_vec_idx", shards_num=1)
        before = self._definitions(client, target)
        assert self.insert(client, target, [deepcopy(sentinel)])[0]["insert_count"] == 1
        self.flush(client, target)
        self.load_collection(client, target)
        self._assert_rows(client, target, expected)
        if source_case == "all_deleted":
            uri, objects = self._capture_snapshot_with_l0(
                client,
                source,
                target,
                snapshot,
                store,
                minio_bucket,
                db_name,
                rows,
                set(source_expected),
                case_id="SI-FN-18",
            )
            self.load_collection(client, source)
            source_expected = {}
            self._assert_rows(client, source, source_expected)
        else:
            self._create_collection(client, source, "src_vec_idx", shards_num=1)
            assert (
                self.describe_collection(client, source)[0]["fields"]
                == self.describe_collection(client, target)[0]["fields"]
            )
            assert self.insert(client, source, deepcopy(rows))[0]["insert_count"] == len(rows)
            self.flush(client, source)
            self.load_collection(client, source)
            self._assert_rows(client, source, source_expected)
            uri, objects = self._capture_lifecycle_snapshot(
                client, source, snapshot, store, minio_bucket, db_name, len(rows), set()
            )

        # Step 2: A manual job must park without exposing any source row, even when its output is zero.
        job_id = self._submit_lifecycle_import(
            url, target, uri, db_name, action == "auto", f"{source_case}/{action}/main"
        )
        state = "Completed" if action == "auto" else "Uncommitted"
        progress = self._wait_for_import(url, job_id, db_name, expected_state=state)
        self._retain_import_resources = progress["state"] not in ("Completed", "Failed")
        assert str(progress["jobId"]) == str(job_id) and progress["state"] == state, progress
        assert progress["importedRows"] == len(source_expected), progress
        job_args = {
            "url": url,
            "job_id": job_id,
            "db_name": db_name,
            "api_key": cf.param_info.param_token,
            "timeout": 30,
        }
        terminal = "Failed" if action == "abort" else "Completed"
        if action != "auto":
            if source_case == "normal":
                updated, inserted = self._snapshot_lifecycle_rows([sentinel["id"], 10001], "during_import")
                updated["score"] += 1
                updated["flag"] = not updated["flag"]
                updated["vec"] = [value + 1.0 for value in updated["vec"]]
                assert self.upsert(client, target, [deepcopy(updated)])[0]["upsert_count"] == 1
                assert self.insert(client, target, [deepcopy(inserted)])[0]["insert_count"] == 1
                expected.update({updated["id"]: updated, inserted["id"]: inserted})
            self._assert_lifecycle_search(client, target, expected)
            if source_case == "normal":
                self._reload_lifecycle_target(client, target, expected, before)
                pending = get_import_progress(**job_args).json()
                assert pending["code"] == 0, pending
                pending = pending["data"]
                assert str(pending["jobId"]) == str(job_id) and pending["state"] == "Uncommitted", pending
                assert pending["importedRows"] == len(source_expected), pending
            else:
                self._assert_rows(client, target, expected)
            operation = commit_import if action == "commit" else abort_import
            assert operation(**job_args).json()["code"] == 0
            progress = self._wait_for_import(url, job_id, db_name, expected_state=terminal)
            self._retain_import_resources = progress["state"] not in ("Completed", "Failed")
        assert progress["state"] == terminal, progress
        if action == "abort":
            assert progress["reason"] == "aborted by user", progress
        else:
            assert progress["importedRows"] == len(source_expected), progress
            expected.update(deepcopy(source_expected))
        assert self.wait_for_index_ready(client, target, "dst_vec_idx", timeout=120)
        self._assert_rows(client, target, expected)
        self._assert_lifecycle_search(client, target, expected)

        # Step 3: Repeating the chosen action is harmless; the opposite terminal action is rejected.
        if action != "auto":
            self._retain_import_resources = True
        if action == "commit":
            assert commit_import(**job_args).json()["code"] == 0
            self._assert_rows(client, target, expected)
            with pytest.raises(MilvusException, match=r"state Completed.*abort not allowed"):
                abort_import(**job_args)
        elif action == "abort":
            assert abort_import(**job_args).json()["code"] == 0
            self._assert_rows(client, target, expected)
            with pytest.raises(MilvusException, match=r"state Failed.*expected Uncommitted"):
                commit_import(**job_args)
        progress = self._wait_for_import(url, job_id, db_name, expected_state=terminal)
        self._retain_import_resources = progress["state"] not in ("Completed", "Failed")
        assert progress["state"] == terminal, progress
        if action == "abort":
            assert progress["reason"] == "aborted by user", progress
        self._reload_lifecycle_target(client, target, expected, before)

        # Step 4: The zero-row auto target and both aborted targets must accept a subsequent normal Import.
        if action == "abort" or (source_case == "all_deleted" and action == "auto"):
            followup = self._snapshot_lifecycle_rows(range(1000, 1016), "followup")
            self._create_collection(client, next_source, "next_vec_idx", shards_num=1)
            assert self.describe_collection(client, next_source)[0]["fields"] == before["collection"]["fields"]
            assert self.insert(client, next_source, deepcopy(followup))[0]["insert_count"] == len(followup)
            self.flush(client, next_source)
            next_uri, next_objects = self._capture_lifecycle_snapshot(
                client, next_source, next_snapshot, store, minio_bucket, db_name, len(followup), set()
            )
            next_job = self._submit_lifecycle_import(
                url, target, next_uri, db_name, True, f"{source_case}/{action}/followup"
            )
            progress = self._wait_for_import(url, next_job, db_name)
            self._retain_import_resources = progress["state"] not in ("Completed", "Failed")
            assert str(progress["jobId"]) == str(next_job) and progress["state"] == "Completed", progress
            assert progress["importedRows"] == len(followup), progress
            expected.update({row["id"]: deepcopy(row) for row in followup})
            assert self.wait_for_index_ready(client, target, "dst_vec_idx", timeout=120)
            self._assert_rows(client, target, expected)
            self._assert_lifecycle_search(client, target, expected)
            self._reload_lifecycle_target(client, target, expected, before)
            previous = self._wait_for_import(url, job_id, db_name, expected_state=terminal)
            self._retain_import_resources = previous["state"] not in ("Completed", "Failed")
            assert previous["state"] == terminal, previous
            if action == "abort":
                assert previous["reason"] == "aborted by user", previous
            assert_snapshot_objects_unchanged(store, minio_bucket, next_objects)
        self._assert_rows(client, source, source_expected)
        assert_snapshot_objects_unchanged(store, minio_bucket, objects)

    @pytest.mark.tags(CaseLabel.L2)
    @pytest.mark.parametrize("group", ["scalar", "array"], ids=["12-scalar-types", "8-array-element-types"])
    def test_snapshot_import_all_scalar_types(self, snapshot_resources, group, db_name):
        """
        target: SI-FN-19, preserve all scalar/Array values, NULLs and explicit output_fields
        method: 1. insert 32 boundary rows 2. snapshot Import 3. assert projections/filters 4. reload and repeat
        expected: one Completed/32-row Import per group; exact typed values and PK sets before/after reload
        """
        client, source, target, snapshot = snapshot_resources
        fields = scalar_fields(group)
        rows = scalar_rows(fields)
        expected = {row["id"]: deepcopy(row) for row in rows}

        # Step 1: Required/nullable pairs coexist; source output must match input truth.
        self._create_scalar_collection(client, source, fields)
        self._create_scalar_collection(client, target, fields)
        assert (
            self.describe_collection(client, source)[0]["fields"]
            == self.describe_collection(client, target)[0]["fields"]
        )
        assert self.insert(client, source, deepcopy(rows))[0]["insert_count"] == 32
        self.flush(client, source)
        self.load_collection(client, source)
        self._assert_scalar_collection(client, source, fields, expected)
        definitions = self._definitions(client, target)

        # Step 2: Fixed Referenced + auto_commit; exactly one Import for this schema.
        self.create_snapshot(client, snapshot, source, db_name=db_name, compaction_protection_seconds=3600)
        uri = self.describe_snapshot(client, snapshot, source, db_name=db_name)[0].s3_location
        url = cf.param_info.param_uri or f"http://{cf.param_info.param_host}:{cf.param_info.param_port}"
        response = self._request_snapshot_import(
            url,
            target,
            uri,
            db_name,
            options={"backup": "true", "source_type": "snapshot", "auto_commit": "true"},
        )
        assert response["code"] == 0 and response["data"]["jobId"], response
        job_id = response["data"]["jobId"]
        log.info(f"SI-FN-19 group={group}, target={target}, job_id={job_id}, uri={uri}")
        progress = self._wait_for_import(url, job_id, db_name)
        self._retain_import_resources = progress["state"] not in ("Completed", "Failed")
        assert str(progress["jobId"]) == str(job_id) and progress["state"] == "Completed", progress
        assert progress["importedRows"] == 32, progress

        # Step 3: Check every field separately, then all fields; repeat after release/load.
        assert self.wait_for_index_ready(client, target, index_name="scalar_vec_idx", timeout=120)
        self.load_collection(client, target)
        for reload in (False, True):
            if reload:
                self.release_collection(client, target)
                self.load_collection(client, target)
            self._assert_scalar_collection(client, target, fields, expected)
            assert self._definitions(client, target) == definitions
        self._assert_scalar_collection(client, source, fields, expected)

    def _create_scalar_collection(self, client, name, fields):
        schema = self.create_schema(client, auto_id=False, enable_dynamic_field=False)[0]
        self.add_field(schema, "id", DataType.INT64, is_primary=True)
        self.add_field(schema, "vec", DataType.FLOAT_VECTOR, dim=DIM)
        for field in fields:
            self.add_field(schema, field.name, field.dtype, **field.options)
        indexes = self.prepare_index_params(client)[0]
        indexes.add_index(field_name="vec", index_name="scalar_vec_idx", index_type="FLAT", metric_type="L2")
        self.create_collection(
            client,
            name,
            schema=schema,
            index_params=indexes,
            shards_num=1,
            consistency_level="Strong",
            force_teardown=False,
        )
        actual = {field["name"]: field for field in self.describe_collection(client, name)[0]["fields"]}
        assert set(actual) == {"id", "vec", *(field.name for field in fields)}
        for field in fields:
            stored = actual[field.name]
            assert stored["type"] == field.dtype and stored.get("nullable", False) == field.nullable, stored
            if field.element_type is not None:
                assert stored["element_type"] == field.element_type, stored
            for key, value in field.options.items():
                if key in ("max_length", "max_capacity"):
                    assert int(stored["params"][key]) == value, stored

    def _assert_scalar_collection(self, client, name, fields, expected):
        projection = ["id", "vec", *(field.name for field in fields)]
        deadline = time.monotonic() + 120
        actual = []
        # Completed can precede QueryNode visibility. Retry only missing rows, never value errors.
        while (remaining := deadline - time.monotonic()) > 0:
            actual = self.query(
                client,
                name,
                filter="",
                output_fields=projection,
                limit=33,
                consistency_level="Strong",
                timeout=min(30, remaining),
            )[0]
            if len(actual) >= len(expected):
                break
            time.sleep(min(1, max(0, deadline - time.monotonic())))
        assert_scalar_rows(actual, expected, fields, projection)
        assert self.query(client, name, filter="", output_fields=["count(*)"])[0] == [{"count(*)": 32}]
        for field in fields:
            selected = ["id", field.name, "vec"]
            actual = self.query(client, name, filter="", output_fields=selected, limit=33)[0]
            assert_scalar_rows(actual, expected, fields, selected)
        for expression, wanted in scalar_filters(fields, expected):
            actual = self.query(client, name, filter=expression, output_fields=["id"], limit=33)[0]
            assert len(actual) == len(wanted), (name, expression, actual, wanted)
            assert {row["id"] for row in actual} == wanted, (name, expression, actual, wanted)

    @pytest.fixture
    def snapshot_lifecycle_resources(self, snapshot_resources, db_name):
        """The parent owns the primary source/target; this fixture adds only the optional followup source."""
        client, source, target, snapshot = snapshot_resources
        next_source, next_snapshot = source + "_followup", snapshot + "_followup"
        try:
            yield client, source, target, snapshot, next_source, next_snapshot
        finally:
            if not self._retain_import_resources and self.has_collection(client, next_source)[0]:
                if next_snapshot in self.list_snapshots(client, next_source, db_name=db_name)[0]:
                    self.drop_snapshot(client, next_snapshot, next_source, db_name=db_name)
                self.drop_collection(client, next_source)
                assert not self.has_collection(client, next_source)[0]

    @staticmethod
    def _snapshot_lifecycle_rows(pks, label):
        """Small, exact float32 input truth shared by initial, sentinel and followup rows."""
        return [
            {
                "id": pk,
                "source_uid": f"{label}_{pk}",
                "score": pk * 10,
                "flag": pk % 2 == 0,
                "tag": label,
                "vec": [(pk * DIM + j) / 4096 for j in range(DIM)],
            }
            for pk in pks
        ]

    def _capture_lifecycle_snapshot(self, client, source, snapshot, store, bucket, db_name, raw_rows, deleted_pks):
        """Missing raw data/L0 is a bounded fixture failure; API/storage/decoder errors propagate."""
        assert raw_rows > 0
        for attempt in range(3):
            self.create_snapshot(client, snapshot, source, db_name=db_name, compaction_protection_seconds=3600)
            uri = self.describe_snapshot(client, snapshot, source, db_name=db_name)[0].s3_location
            uri_bucket, key = unquote(urlsplit(uri).path.lstrip("/")).split("/", 1)
            assert uri_bucket == bucket
            metadata = json.loads(object_bytes(store, bucket, key))
            assert metadata["layout"] in ("SnapshotLayoutReferenced", 1)
            # An empty/compacted snapshot is a missing fixture, never a successful zero-row input.
            objects = read_snapshot_objects(store, bucket, uri) if metadata.get("manifest_list") else {}
            segments = [
                _segment_header(objects[path], int(metadata["format_version"]))
                for path in metadata.get("manifest_list", [])
            ]
            data = [s for s in segments if s["segment_level"] != 1 and s["num_of_rows"] > 0]
            count = sum(s["num_of_rows"] for s in data)
            assert count <= raw_rows, (count, raw_rows)
            actual_deleted = set()
            if count == raw_rows:
                _, _, objects, actual_deleted = read_snapshot_inventory(store, bucket, uri)
                assert actual_deleted <= deleted_pks, actual_deleted
                if actual_deleted == deleted_pks:
                    log.info(
                        f"SI-FN-18 fixture={snapshot}, raw_rows={count}, applicable_deleted_pks={sorted(actual_deleted)}"
                    )
                    return uri, objects
            log.warning(
                f"SI-FN-18 incomplete fixture attempt={attempt + 1}, raw_rows={count}, deleted={len(actual_deleted)}"
            )
            self.drop_snapshot(client, snapshot, source, db_name=db_name)
            if attempt < 2:
                time.sleep(2)
        pytest.fail(
            f"SI-FN-18 Blocked: real data/delete fixture unavailable after 3 captures: rows={count}, deletes={actual_deleted}"
        )

    def _submit_lifecycle_import(self, url, target, uri, db_name, auto_commit, phase):
        response = self._request_snapshot_import(
            url,
            target,
            uri,
            db_name,
            options={"backup": "true", "source_type": "snapshot", "auto_commit": str(auto_commit).lower()},
        )
        assert response["code"] == 0, response
        job_id = response["data"]["jobId"]
        assert job_id
        log.info(f"SI-FN-18 phase={phase}, target={target}, job_id={job_id}")
        return job_id

    def _reload_lifecycle_target(self, client, target, expected, before):
        self._assert_rows(client, target, expected)
        assert self._definitions(client, target) == before
        self.release_collection(client, target)
        assert self.get_load_state(client, target)[0]["state"].name == "NotLoad"
        self.load_collection(client, target)
        assert self.get_load_state(client, target)[0]["state"].name == "Loaded"
        self._assert_rows(client, target, expected)
        self._assert_lifecycle_search(client, target, expected)
        assert self._definitions(client, target) == before

    def _assert_lifecycle_search(self, client, target, expected):
        """FLAT/L2 checks also work when the sentinel is the only visible row."""
        keys = sorted(expected)
        queries = [expected[pk]["vec"] for pk in keys[:: max(1, len(keys) // 3)][:3]]
        limit = min(5, len(expected))
        results = self.search(
            client,
            target,
            data=queries,
            anns_field="vec",
            limit=limit,
            output_fields=FIELDS[1:-1],
            search_params={"metric_type": "L2"},
            consistency_level="Strong",
            timeout=30,
        )[0]
        assert len(results) == len(queries)
        for vector, hits in zip(queries, results):
            distances = {
                pk: float(np.sum((np.asarray(row["vec"], dtype=np.float64) - vector) ** 2))
                for pk, row in expected.items()
            }
            cutoff = sorted(distances.values())[limit - 1]
            strict = {pk for pk, value in distances.items() if value < cutoff}
            allowed = {pk for pk, value in distances.items() if value <= cutoff}
            ids = {hit["id"] for hit in hits}
            assert len(hits) == len(ids) == limit and strict <= ids <= allowed
            for hit in hits:
                assert hit["entity"] == {name: expected[hit["id"]][name] for name in FIELDS[1:-1]}
                assert hit["distance"] == pytest.approx(distances[hit["id"]], rel=1e-5, abs=1e-6)
            assert [hit["distance"] for hit in hits] == sorted(hit["distance"] for hit in hits)

    @pytest.fixture
    def snapshot_ownership_resources(self, snapshot_resources, minio_host, minio_bucket, db_name):
        client, source, target, snapshot = snapshot_resources
        targets = {"preindexed": target, "unindexed": target + "_unindexed"}
        cfg = get_minio_config(minio_host, minio_bucket)
        store, bucket = new_minio_client(cfg), cfg["bucket"]
        prefix = f"snapshot_import_fn17_{uuid4().hex}/export_a/"
        owned_snapshots = []
        assert not list(store.list_objects(bucket, prefix=prefix, recursive=True))

        def capture(
            name,
            snap,
            index_name,
            index_type,
            index_params,
            *,
            minimum_rows,
            require_pk_manifest=False,
            retry_missing=True,
        ):
            deadline = time.monotonic() + 120
            owned_snapshots.append((name, snap))
            fields = {f["name"]: f for f in self.describe_collection(client, name)[0]["fields"]}
            collection_id = self.describe_collection(client, name)[0]["collection_id"]
            while True:
                self.create_snapshot(client, snap, name, db_name=db_name, compaction_protection_seconds=3600)
                uri = self.describe_snapshot(client, snap, name, db_name=db_name)[0].s3_location
                try:
                    evidence = inspect_snapshot_ownership(
                        store,
                        bucket,
                        uri,
                        collection_id,
                        fields["vec"]["field_id"],
                        index_name,
                        index_type,
                        index_params,
                        minimum_rows=minimum_rows,
                        pk_field_id=fields["id"]["field_id"],
                        require_pk_manifest=require_pk_manifest,
                    )
                    return uri, evidence
                except IndexEvidencePending as exc:
                    if not retry_missing:
                        raise AssertionError(f"FN-17 index missing on reload: {exc}") from exc
                    self.drop_snapshot(client, snap, name, db_name=db_name)
                    assert time.monotonic() < deadline, f"FN-17 index evidence NotCovered after 120s: {exc}"
                    time.sleep(min(2, max(0, deadline - time.monotonic())))

        try:
            yield client, source, targets, snapshot, store, bucket, prefix, capture
        finally:
            if not self._retain_import_resources:
                remove_snapshot_export(store, bucket, prefix)
                for name, snap in reversed(owned_snapshots):
                    if (
                        self.has_collection(client, name)[0]
                        and snap in self.list_snapshots(client, name, db_name=db_name)[0]
                    ):
                        self.drop_snapshot(client, snap, name, db_name=db_name)
                if self.has_collection(client, targets["unindexed"])[0]:
                    self.drop_collection(client, targets["unindexed"])
            else:
                log.warning(f"Export/Import may be active; retaining FN-17 targets and private bundle={prefix}")

    def _create_owned_snapshot_collection(self, client, name, mmap):
        schema = self.create_schema(client, auto_id=False, enable_dynamic_field=False)[0]
        for field, dtype, options in (
            ("id", DataType.INT64, {"is_primary": True}),
            ("marker", DataType.INT64, {}),
            ("vec", DataType.FLOAT_VECTOR, {"dim": DIM}),
            ("text_a", DataType.TEXT, {}),
            ("text_b", DataType.TEXT, {}),
        ):
            self.add_field(schema, field, dtype, **options)
        self.create_collection(
            client, name, schema=schema, shards_num=1, consistency_level="Strong", force_teardown=False
        )
        self.alter_collection_properties(client, name, {"mmap.enabled": mmap})
        return {f["name"]: f for f in self.describe_collection(client, name)[0]["fields"]}

    def _create_owned_index(self, client, name, index_name, index_type, index_params):
        indexes = self.prepare_index_params(client)[0]
        indexes.add_index(
            field_name="vec",
            index_name=index_name,
            index_type=index_type,
            metric_type="L2",
            params=index_params,
        )
        self.create_index(client, name, indexes, timeout=300)

    def _assert_owned_snapshot_rows(self, client, name, expected_rows):
        """Bound TEXT response sizes; count and all batches share one 300s budget."""
        expected = {row["id"]: row for row in expected_rows}
        assert set(expected) == set(range(len(expected_rows)))
        deadline = time.monotonic() + 300

        def query(**kwargs):
            remaining = deadline - time.monotonic()
            assert remaining > 0, f"FN-17 {name} full-row verification exceeded 300s"
            return self.query(client, name, consistency_level="Strong", timeout=min(30, remaining), **kwargs)[0]

        while True:
            count = query(filter="", output_fields=["count(*)"])[0]["count(*)"]
            if count >= len(expected):
                break
            assert time.monotonic() < deadline
            time.sleep(min(1, max(0, deadline - time.monotonic())))
        assert count == len(expected), count
        for start in range(0, len(expected_rows), 256):
            stop = min(start + 256, len(expected_rows))
            actual = query(
                filter=f"id >= {start} and id < {stop}",
                output_fields=["id", "marker", "vec", "text_a", "text_b"],
                limit=stop - start + 1,
            )
            assert len(actual) == stop - start and {row["id"] for row in actual} == set(range(start, stop))
            for row in actual:
                assert set(row) == {"id", "marker", "vec", "text_a", "text_b"}
                truth = expected[row["id"]]
                assert row["marker"] == truth["marker"]
                np.testing.assert_array_equal(np.asarray(row["vec"], dtype=np.float32), truth["vec"])
                for field in ("text_a", "text_b"):
                    assert row[field] == truth[field], (name, row["id"], field)
                    assert len(row[field].encode("utf-8")) == len(truth[field].encode("utf-8"))

    def _assert_owned_snapshot_search(self, client, name, rows, index, evidence, *, reloaded=False):
        index_name, index_type, index_params = index
        wait_for_owned_indexes(client, name, evidence, index_name, index_type, len(rows), reloaded=reloaded)
        exact = index_type == "IVF_FLAT"
        search_params = {"nprobe": index_params["nlist"]} if exact else {"ef": 128}
        queries = [rows[pk]["vec"] for pk in (0, 2048, 4095)]
        results = self.search(
            client,
            name,
            data=queries,
            anns_field="vec",
            limit=5,
            output_fields=["marker"],
            search_params={"metric_type": "L2", "params": search_params},
            consistency_level="Strong",
            timeout=60,
        )[0]
        assert_owned_index_search(results, queries, rows, required_hits=5 if exact else 4)

    def _create_function_collection(self, client, name, family, input_type, tei_endpoint, with_output=True):
        schema = self.create_schema(client, auto_id=False, enable_dynamic_field=False)[0]
        self.add_field(schema, "id", DataType.INT64, is_primary=True)
        options = {"enable_analyzer": True, "analyzer_params": {"tokenizer": "standard"}}
        if input_type == DataType.VARCHAR:
            options["max_length"] = 65535
        self.add_field(schema, "doc", input_type, **options)
        self.add_field(schema, "marker", DataType.INT64)
        self.add_field(schema, "vec", DataType.FLOAT_VECTOR, dim=DIM)
        indexes = self.prepare_index_params(client)[0]
        indexes.add_index(field_name="vec", index_name="vec_idx", index_type="FLAT", metric_type="L2")
        if with_output:
            dtype, field, function, index_type, metric, params = function_spec(family, tei_endpoint)
            self.add_field(schema, "output", dtype, **field)
            schema.add_function(function)
            indexes.add_index(
                field_name="output", index_name="output_idx", index_type=index_type, metric_type=metric, params=params
            )
        self.create_collection(
            client,
            name,
            schema=schema,
            index_params=indexes,
            shards_num=1,
            consistency_level="Strong",
            force_teardown=False,
        )
        return {f["name"]: f for f in self.describe_collection(client, name)[0]["fields"]}

    def _import_function_snapshot(self, target, uri, db_name):
        url = cf.param_info.param_uri or f"http://{cf.param_info.param_host}:{cf.param_info.param_port}"
        response = self._request_snapshot_import(
            url,
            target,
            uri,
            db_name,
            options={"backup": "true", "source_type": "snapshot", "auto_commit": "true"},
        )
        assert response["code"] == 0 and response["data"]["jobId"], response
        job_id = response["data"]["jobId"]
        log.info(f"SI-FN-14 Import job_id={job_id}, target={target}, uri={uri}")
        progress = self._wait_for_import(url, job_id, db_name)
        self._retain_import_resources = progress["state"] not in ("Completed", "Failed")
        return progress

    def _assert_function_payload(self, client, name, rows):
        expected = {row["id"]: row for row in rows}
        deadline = time.monotonic() + 120
        actual = []
        # Completed does not guarantee that the loaded target already sees the new segments.
        while (remaining := deadline - time.monotonic()) > 0:
            actual = self.query(
                client,
                name,
                filter="",
                output_fields=["id", "doc", "marker", "vec"],
                limit=len(expected) + 1,
                consistency_level="Strong",
                timeout=min(30, remaining),
            )[0]
            if len(actual) >= len(expected):
                break
            time.sleep(min(1, max(0, deadline - time.monotonic())))
        assert len(actual) == len(expected), (name, len(actual), len(expected))
        assert {row["id"] for row in actual} == set(expected)
        for row in actual:
            original = expected[row["id"]]
            assert row["doc"] == original["doc"] and row["marker"] == original["marker"]
            np.testing.assert_array_equal(np.asarray(row["vec"], dtype=np.float32), original["vec"])

    def _read_function_outputs(self, client, name, family):
        rows = self.query(client, name, filter="", output_fields=["id", "output"], limit=100)[0]
        assert len(rows) == len({row["id"] for row in rows}), "Duplicate query PKs"
        return {row["id"]: normalize_output(family, row["output"]) for row in rows}

    def _assert_function_search(self, client, name, family, rows, outputs):
        query_row = rows[0]
        query_pk = query_row["id"]
        limit = 5
        if family == "minhash":
            data, metric = [query_row["doc"]], "MHJACCARD"
        else:
            data, metric = [list(outputs[query_pk])], "L2"
        results = self.search(
            client,
            name,
            data=data,
            anns_field="output",
            limit=limit,
            search_params={"metric_type": metric, "params": {}},
            output_fields=["id", "marker"],
        )[0]
        assert len(results) == 1
        hits = results[0]
        assert (1 <= len(hits) <= limit) if family == "minhash" else len(hits) == limit
        ids = [hit["id"] for hit in hits]
        expected = {row["id"]: row for row in rows}
        assert len(ids) == len(set(ids)) and set(ids) <= set(expected)
        distances = [hit["distance"] for hit in hits]
        assert all(np.isfinite(distance) for distance in distances)
        assert distances == sorted(distances, reverse=metric == "MHJACCARD")
        if family == "minhash":
            scores_by_pk = dict(zip(ids, distances))
            for pk in (query_pk, rows[1]["id"]):
                assert scores_by_pk.get(pk) == pytest.approx(1.0), (pk, hits)
        else:
            assert family == "embedding_float"
            assert set(outputs) == set(expected)
            query = np.asarray(data[0], dtype=np.float64)
            exact_distances = {
                pk: float(np.sum((np.asarray(vector, dtype=np.float64) - query) ** 2)) for pk, vector in outputs.items()
            }
            cutoff = sorted(exact_distances.values())[4]
            tolerance = 1e-6 + 1e-5 * abs(cutoff)
            required = {pk for pk, distance in exact_distances.items() if distance < cutoff - tolerance}
            allowed = {pk for pk, distance in exact_distances.items() if distance <= cutoff + tolerance}
            assert required <= set(ids) <= allowed, (ids, required, allowed)
            for hit in hits:
                assert hit["distance"] == pytest.approx(exact_distances[hit["id"]], rel=1e-5, abs=1e-6)
        for hit in hits:
            assert set(hit["entity"]) == {"id", "marker"}
            assert hit["entity"]["id"] == hit["id"]
            assert hit["entity"]["marker"] == expected[hit["id"]]["marker"]

    @pytest.fixture
    def snapshot_auto_id_resources(self, snapshot_resources, minio_host, minio_bucket):
        client, source, target, snapshot = snapshot_resources
        cfg = get_minio_config(minio_host, minio_bucket)
        store, bucket = new_minio_client(cfg), cfg["bucket"]
        prefix = f"snapshot_import_fn13_{uuid4().hex}/export_a/"
        assert not list(store.list_objects(bucket, prefix=prefix, recursive=True)), prefix
        try:
            yield client, source, target, snapshot, prefix
        finally:
            if self._retain_import_resources:
                log.warning(f"Export/Import may be active; retaining {prefix}")
            else:
                remove_snapshot_export(store, bucket, prefix)

    def _request_snapshot_import(self, url, collection_name, uri, db_name, options, partition_name=""):
        """Submit one snapshot URI with the given options and optional target partition.

        Teardown retains the inputs if creation returned a job or could not be confirmed.
        Callers check admission or wait for the job separately.
        """
        __tracebackhide__ = True
        self._retain_import_resources = True
        payload = {
            "collectionName": collection_name,
            "dbName": db_name,
            "partitionName": partition_name,
            "files": [[uri]],
            "options": options,
        }
        result, job_id, uncertain = request_snapshot_import(url, payload, cf.param_info.param_token)
        self._retain_import_resources = bool(job_id) or uncertain
        return result

    def _assert_snapshot_import_admission_rejected(self, url, target, uri, db_name, reason):
        """Check the create error for the snapshot URI against the expected reason."""
        result = self._request_snapshot_import(
            url,
            target,
            uri,
            db_name,
            options={"backup": "true", "source_type": "snapshot", "auto_commit": "true"},
        )
        assert result["code"] != 0 and not self._retain_import_resources, result
        assert re.search(reason, result.get("message", ""), re.IGNORECASE), result
        log.info(f"Snapshot Import admission rejected for {target}: {result['message']}")

    def _create_default_fields_collection(self, client, name, field_specs):
        schema = self.create_schema(client, auto_id=False, enable_dynamic_field=False)[0]
        self.add_field(schema, "id", DataType.INT64, is_primary=True)
        self.add_field(schema, "vec", DataType.FLOAT_VECTOR, dim=DIM)
        for field, dtype, options in field_specs:
            self.add_field(schema, field, dtype, **options)
        indexes = self.prepare_index_params(client)[0]
        indexes.add_index(field_name="vec", index_name="vec_idx", index_type="FLAT", metric_type="L2")
        self.create_collection(
            client,
            name,
            schema=schema,
            index_params=indexes,
            shards_num=1,
            consistency_level="Strong",
            force_teardown=False,
        )
        fields = {f["name"]: f for f in self.describe_collection(client, name)[0]["fields"]}
        assert set(fields) == {"id", "vec", *(s[0] for s in field_specs)}
        return fields

    def _default_snapshot_uri(self, client, source, snapshot, export_prefix, layout, db_name):
        self.create_snapshot(client, snapshot, source, db_name=db_name)
        uri = self.describe_snapshot(client, snapshot, source, db_name=db_name)[0].s3_location
        assert uri
        if layout == "self_contained":
            url = cf.param_info.param_uri or f"http://{cf.param_info.param_host}:{cf.param_info.param_port}"
            self._retain_import_resources = True
            submit, export_id, self._retain_import_resources = export_snapshot(
                url, source, snapshot, export_prefix, db_name, cf.param_info.param_token
            )
            assert export_id, submit
            exported = wait_for_snapshot_export(url, export_id, db_name, cf.param_info.param_token)
            self._retain_import_resources = False
            assert submit["code"] == 0, submit
            assert exported["state"] == "ExportSnapshotCompleted", exported
            assert exported["collectionName"] == source and exported["snapshotName"] == snapshot
            uri = exported["snapshotMetadataURI"]
            assert uri
        return uri

    @pytest.fixture
    def snapshot_default_resources(self, snapshot_resources, minio_host, minio_bucket):
        client, source, target, snapshot = snapshot_resources
        cfg = get_minio_config(minio_host, minio_bucket)
        store, bucket = new_minio_client(cfg), cfg["bucket"]
        prefix = f"snapshot_import_fn10_{uuid4().hex}/export_a/"
        assert not list(store.list_objects(bucket, prefix=prefix, recursive=True)), prefix
        try:
            yield client, source, target, snapshot, prefix
        finally:
            if self._retain_import_resources:
                log.warning(f"Export/Import may be active; retaining {prefix}")
            else:
                remove_snapshot_export(store, bucket, prefix)

    def _create_field_id_collection(self, client, name, scalar_names):
        schema = self.create_schema(client, auto_id=False, enable_dynamic_field=False)[0]
        self.add_field(schema, "id", DataType.INT64, is_primary=True)
        for field in scalar_names:
            self.add_field(schema, field, DataType.INT64)
        self.add_field(schema, "vec", DataType.FLOAT_VECTOR, dim=DIM)
        indexes = self.prepare_index_params(client)[0]
        indexes.add_index(field_name="vec", index_name="vec_idx", index_type="FLAT", metric_type="L2")
        self.create_collection(
            client,
            name,
            schema=schema,
            index_params=indexes,
            shards_num=1,
            consistency_level="Strong",
            force_teardown=False,
        )

    def _assert_field_id_rows(self, client, name, expected, scalar_names, case_id="SI-FN-09"):
        started = time.monotonic()
        deadline = started + 120
        initial_rows = None
        polls = 0
        while True:
            rows = self.query(
                client,
                name,
                filter="id >= 0",
                output_fields=["id", *scalar_names, "vec"],
                limit=len(expected) + 1,
                consistency_level="Strong",
                timeout=30,
            )[0]
            polls += 1
            if initial_rows is None:
                initial_rows = len(rows)
            if len(rows) >= len(expected) or time.monotonic() >= deadline:
                break
            time.sleep(1)
        log.info(
            f"{case_id} visibility collection={name}, initial_rows={initial_rows}, rows={len(rows)}, "
            f"polls={polls}, elapsed_seconds={time.monotonic() - started:.3f}"
        )
        assert len(rows) == len(expected), (len(rows), len(expected))
        actual = {row["id"]: row for row in rows}
        assert len(actual) == len(rows) and actual.keys() == expected.keys()
        for pk, truth in expected.items():
            for field in ("id", *scalar_names):
                assert actual[pk][field] == truth[field], (pk, field, actual[pk][field], truth[field])
            np.testing.assert_array_equal(actual[pk]["vec"], truth["vec"], err_msg=f"PK={pk}")
        count = self.query(client, name, filter="", output_fields=["count(*)"], consistency_level="Strong", timeout=30)[
            0
        ][0]["count(*)"]
        assert count == len(expected), count

    @pytest.fixture
    def snapshot_field_id_resources(self, snapshot_resources, minio_host, minio_bucket):
        client, source, target, snapshot = snapshot_resources
        cfg = get_minio_config(minio_host, minio_bucket)
        store, bucket = new_minio_client(cfg), cfg["bucket"]
        prefix = f"snapshot_import_fn09_{uuid4().hex}/export_a/"
        assert not list(store.list_objects(bucket, prefix=prefix, recursive=True)), prefix
        try:
            yield client, source, target, snapshot, prefix
        finally:
            if self._retain_import_resources:
                log.warning(f"Export/Import may be active; retaining {prefix}")
            else:
                remove_snapshot_export(store, bucket, prefix)

    @pytest.fixture
    def snapshot_mapping_resources(self, snapshot_resources, minio_host, minio_bucket):
        client, source, target, snapshot = snapshot_resources
        merged = f"{target}_merged"
        cfg = get_minio_config(minio_host, minio_bucket)
        store, bucket = new_minio_client(cfg), cfg["bucket"]
        prefix = f"snapshot_import_fn08_{uuid4().hex}/export_a/"
        assert not list(store.list_objects(bucket, prefix=prefix, recursive=True)), prefix
        try:
            yield client, source, (target, merged), snapshot, prefix
        finally:
            if self._retain_import_resources:
                log.warning(f"Export/Import may be active; retaining {merged}, {prefix}")
            else:
                remove_snapshot_export(store, bucket, prefix)
                if self.has_collection(client, merged)[0]:
                    self.drop_collection(client, merged)
                    assert not self.has_collection(client, merged)[0]

    @staticmethod
    def _assert_routing_snapshot_input(metadata, data, deletes):
        partitions = {name: int(pid) for name, pid in metadata["collection"]["partitions"].items()}
        expected_counts = {"_default": 0, "A": 32, "B": 32, "C": 32, "empty_source": 0}
        assert set(partitions) == set(expected_counts), partitions
        assert len(set(partitions.values())) == len(partitions) and all(pid > 0 for pid in partitions.values())
        assert int(metadata["collection"]["num_shards"]) == 2
        assert not deletes, "FN-06 fixture must not contain L0"
        assert all(s["partition_id"] in partitions.values() for s in data)
        counts = {
            name: sum(s["num_of_rows"] for s in data if s["partition_id"] == pid) for name, pid in partitions.items()
        }
        assert counts == expected_counts, f"FN-06 snapshot input not fully captured: {counts}"

    @pytest.fixture
    def snapshot_routing_resources(self, snapshot_resources, minio_host, minio_bucket):
        """Own FN-06's second target and optional export, preserving resources for active jobs."""
        client, source, target, snapshot = snapshot_resources
        named_target = f"{target}_named"
        cfg = get_minio_config(minio_host, minio_bucket)
        store, bucket = new_minio_client(cfg), cfg["bucket"]
        prefix = f"snapshot_import_fn06_{uuid4().hex}/export_a/"
        assert not list(store.list_objects(bucket, prefix=prefix, recursive=True)), prefix
        try:
            yield client, source, (target, named_target), snapshot, store, bucket, prefix
        finally:
            if self._retain_import_resources:
                log.warning(f"Export/Import may be active; retaining {named_target}, {prefix}")
            else:
                remove_snapshot_export(store, bucket, prefix)
                if self.has_collection(client, named_target)[0]:
                    self.drop_collection(client, named_target)
                    assert not self.has_collection(client, named_target)[0]

    @staticmethod
    def _partition_delete_fixture_ready(metadata, data, deletes):
        partitions = {name: int(pid) for name, pid in metadata["collection"]["partitions"].items()}
        assert set(partitions) == {"_default", "A", "B"}, partitions
        assert len(set(partitions.values())) == 3 and all(pid > 0 for pid in partitions.values())
        counts = {
            name: sum(s["num_of_rows"] for s in data if s["partition_id"] == pid) for name, pid in partitions.items()
        }
        assert counts["_default"] == 0 and counts["A"] <= 65 and counts["B"] <= 65, counts
        assert all(s["partition_id"] in (partitions["A"], partitions["B"]) for s in data)
        channels = {
            name: {s["channel_name"] for s in data if s["partition_id"] == partitions[name]} for name in ("A", "B")
        }
        active = {scope: records for scope, records in deletes.items() if records}
        for (channel, partition), records in active.items():
            assert partition == partitions["A"] and {pk for pk, _ in records} == {10}, active
            if channel not in channels["A"] & channels["B"]:
                return False
        return counts["A"] == counts["B"] == 65 and len(channels["A"]) == len(channels["B"]) == 2 and bool(active)

    @pytest.fixture
    def snapshot_partition_resources(self, snapshot_resources, minio_host, minio_bucket):
        client, source, target, snapshot = snapshot_resources
        merged = f"{target}_merged"
        cfg = get_minio_config(minio_host, minio_bucket)
        store, bucket = new_minio_client(cfg), cfg["bucket"]
        prefix = f"snapshot_import_fn05_{uuid4().hex}/export_a/"
        assert not list(store.list_objects(bucket, prefix=prefix, recursive=True)), prefix
        try:
            yield client, source, (target, merged), snapshot, store, bucket, prefix
        finally:
            if self._retain_import_resources:
                log.warning(f"Export/Import may be active; retaining {merged}, {prefix}")
            else:
                remove_snapshot_export(store, bucket, prefix)
                if self.has_collection(client, merged)[0]:
                    self.drop_collection(client, merged)
                    assert not self.has_collection(client, merged)[0]

    @pytest.fixture
    def snapshot_reinsert_resources(self, snapshot_resources, minio_host, minio_bucket):
        """Own the FN-03 export prefix; the parent fixture owns collections and the snapshot."""
        client, source, target, snapshot = snapshot_resources
        cfg = get_minio_config(minio_host, minio_bucket)
        store, bucket = new_minio_client(cfg), cfg["bucket"]
        prefix = f"snapshot_import_fn03_{uuid4().hex}/export_a/"
        assert not list(store.list_objects(bucket, prefix=prefix, recursive=True)), prefix
        try:
            yield client, source, target, snapshot, store, bucket, prefix
        finally:
            if self._retain_import_resources:
                log.warning(f"Export/Import may be active; retaining {prefix}")
            else:
                remove_snapshot_export(store, bucket, prefix)

    def _capture_snapshot_with_l0(
        self,
        client,
        source,
        target,
        snapshot,
        store,
        bucket,
        db_name,
        rows,
        deleted_pks,
        *,
        case_id,
        pk_type=DataType.INT64,
        reinserted=(),
        target_shards=1,
    ):
        """Capture raw rows plus the exact applicable L0 PKs on a fresh source per attempt.

        The caller owns the named source and snapshot. The helper drops incomplete captures
        before rebuilding and leaves the accepted capture for the caller to export or import.
        """
        assert deleted_pks
        expected_rows = len(rows) + len(reinserted)
        target_info = self.describe_collection(client, target)[0]
        collection_ids = set()
        for attempt in range(1, 4):
            self._create_collection(client, source, "src_vec_idx", pk_type=pk_type, shards_num=1)
            source_info = self.describe_collection(client, source)[0]
            assert source_info["num_shards"] == 1 and target_info["num_shards"] == target_shards
            assert source_info["fields"] == target_info["fields"]
            collection_id = source_info["collection_id"]
            assert collection_id not in collection_ids, collection_id
            collection_ids.add(collection_id)

            assert self.insert(client, source, deepcopy(rows))[0]["insert_count"] == len(rows)
            self.flush(client, source)
            assert self.delete(client, source, ids=sorted(deleted_pks))[0]["delete_count"] == len(deleted_pks)
            if reinserted:
                assert self.insert(client, source, deepcopy(reinserted))[0]["insert_count"] == len(reinserted)
            # CreateSnapshot persists earlier L1 and L0 writes at its WAL boundary.
            uri, _, segments, objects, deleted = self._capture_snapshot_input(
                client, source, snapshot, store, bucket, db_name, pk_type=pk_type
            )
            row_count = sum(s["num_of_rows"] for s in segments if s["segment_level"] != 1)
            assert row_count <= expected_rows and deleted <= deleted_pks, (row_count, sorted(deleted))
            evidence = (
                f"{case_id} L0 fixture attempt={attempt}, source_id={collection_id}, "
                f"rows={row_count}/{expected_rows}, deletes={len(deleted)}/{len(deleted_pks)}, "
                f"missing_delete_pks={sorted(deleted_pks - deleted)}"
            )
            if row_count == expected_rows and deleted == deleted_pks:
                log.info(f"{evidence}, captured")
                return uri, objects

            log.warning(f"{evidence}, incomplete")
            self._discard_l0_source(client, source, (snapshot,), db_name)
        pytest.fail(f"{evidence}. L0 fixture preparation failed after 3 fresh sources; Import was not submitted")

    def _capture_snapshot_input(self, client, source, snapshot, store, bucket, db_name, pk_type=DataType.INT64):
        """Capture once and return its inventory, including a valid empty capture."""
        self.create_snapshot(client, snapshot, source, db_name=db_name, compaction_protection_seconds=3600)
        uri = self.describe_snapshot(client, snapshot, source, db_name=db_name)[0].s3_location
        return uri, *read_snapshot_inventory(store, bucket, uri, pk_type=pk_type, allow_empty=True)

    def _discard_l0_source(self, client, source, snapshots, db_name):
        """Remove one incomplete capture and its source before replaying fixture writes."""
        for snapshot in reversed(snapshots):
            assert self.drop_snapshot(client, snapshot, source, db_name=db_name)[1]
        assert self.drop_collection(client, source)[1]
        assert not self.has_collection(client, source)[0]

    @pytest.fixture
    def snapshot_l0_resources(self, snapshot_resources, minio_host, minio_bucket):
        """Add one private export prefix; the parent fixture owns collections and the snapshot."""
        client, source, target, snapshot = snapshot_resources
        cfg = get_minio_config(minio_host, minio_bucket)
        store, bucket = new_minio_client(cfg), cfg["bucket"]
        prefix = f"snapshot_import_fn02_{uuid4().hex}/export_a/"
        assert not list(store.list_objects(bucket, prefix=prefix, recursive=True)), prefix
        try:
            yield client, source, target, snapshot, store, bucket, prefix
        finally:
            if self._retain_import_resources:
                log.warning(f"Export/Import may be active; retaining {prefix}")
            else:
                remove_snapshot_export(store, bucket, prefix)

    @pytest.fixture
    def snapshot_pair_resources(self, snapshot_resources, minio_host, minio_bucket, db_name):
        """Extend the existing fixture with a second snapshot/target and private export roots."""
        client, source, target_s1, snapshot_s1 = snapshot_resources
        target_s2, snapshot_s2 = f"{target_s1}_s2", f"{snapshot_s1}_s2"
        cfg = get_minio_config(minio_host, minio_bucket)
        store, bucket = new_minio_client(cfg), cfg["bucket"]
        root = f"snapshot_import_fn01_{uuid4().hex}"
        export_prefixes = (f"{root}/export_a/", f"{root}/export_b/")
        for prefix in export_prefixes:
            assert not list(store.list_objects(bucket, prefix=prefix, recursive=True)), prefix
        try:
            yield client, source, (target_s1, target_s2), (snapshot_s1, snapshot_s2), store, bucket, export_prefixes
        finally:
            if self._retain_import_resources:
                log.warning(f"Export/Import may be active; retaining {target_s2}, {snapshot_s2}, {root}")
            else:
                for prefix in export_prefixes:
                    remove_snapshot_export(store, bucket, prefix)
                if self.has_collection(client, source)[0]:
                    if snapshot_s2 in self.list_snapshots(client, source, db_name=db_name)[0]:
                        self.drop_snapshot(client, snapshot_s2, source, db_name=db_name)
                if self.has_collection(client, target_s2)[0]:
                    self.drop_collection(client, target_s2)
                    assert not self.has_collection(client, target_s2)[0]

    @pytest.fixture
    def snapshot_exports(self, snapshot_resources, minio_host, minio_bucket):
        """Own two export prefixes; never delete them while export/Import may be active."""
        cfg = get_minio_config(minio_host, minio_bucket)
        store, bucket = new_minio_client(cfg), cfg["bucket"]
        root = f"snapshot_import_sm02_{uuid4().hex}"
        export_a, export_b = f"{root}/export_a/", f"{root}/export_b/"
        for prefix in (export_a, export_b):
            assert not list(store.list_objects(bucket, prefix=prefix, recursive=True)), prefix
        try:
            yield store, bucket, export_a, export_b
        finally:
            if self._retain_import_resources:
                log.warning(f"Export/Import may be active; retaining {export_a}, {export_b}")
            else:
                for prefix in (export_a, export_b):
                    remove_snapshot_export(store, bucket, prefix)

    @pytest.fixture
    def snapshot_resources(self, db_name):
        """Clean up test-owned resources unless an Import may still be using them."""
        client = self._client(db_name=db_name)
        prefix = f"{self.__class__.__name__[:40]}_{uuid4().hex[:10]}"
        source, target, snapshot = f"{prefix}_src", f"{prefix}_dst", f"{prefix}_snapshot"
        self._retain_import_resources = False
        try:
            yield client, source, target, snapshot
        finally:
            try:
                if self._retain_import_resources:
                    log.warning(f"Import terminal state unknown; retaining {source}, {target}, {snapshot}")
                else:
                    if self.has_collection(client, source)[0]:
                        if snapshot in self.list_snapshots(client, source, db_name=db_name)[0]:
                            # Export completion can precede asynchronous source-pin release.
                            deadline = time.monotonic() + 60
                            while True:
                                try:
                                    client.drop_snapshot(snapshot, source, db_name=db_name, timeout=30)
                                    break
                                except MilvusException as err:
                                    if err.code != 2601 or time.monotonic() >= deadline:
                                        raise
                                    time.sleep(1)
                    for name in (target, source):
                        if self.has_collection(client, name)[0]:
                            self.drop_collection(client, name)
                            assert not self.has_collection(client, name)[0]
            finally:
                self.close(client)

    def _create_collection(self, client, name, index_name, pk_type=DataType.INT64, auto_id=False, **kwargs):
        assert pk_type in (DataType.INT64, DataType.VARCHAR), pk_type
        pk_options = {"is_primary": True}
        if pk_type == DataType.VARCHAR:
            pk_options["max_length"] = 64
        schema = self.create_schema(client, auto_id=auto_id, enable_dynamic_field=False)[0]
        for field, dtype, options in (
            ("id", pk_type, pk_options),
            ("source_uid", DataType.VARCHAR, {"max_length": 64}),
            ("score", DataType.INT64, {}),
            ("flag", DataType.BOOL, {}),
            ("tag", DataType.VARCHAR, {"max_length": 64}),
            ("vec", DataType.FLOAT_VECTOR, {"dim": DIM}),
        ):
            self.add_field(schema, field, dtype, **options)
        indexes = self.prepare_index_params(client)[0]
        indexes.add_index(field_name="vec", index_name=index_name, index_type="FLAT", metric_type="L2")
        self.create_collection(
            client,
            name,
            schema=schema,
            index_params=indexes,
            consistency_level="Strong",
            force_teardown=False,
            **kwargs,
        )

    @staticmethod
    def _wait_for_import(url, job_id, db_name, timeout=600, expected_state="Completed"):
        deadline = time.monotonic() + timeout
        last_data = None
        last_state = None
        while time.monotonic() < deadline:
            response = get_import_progress(
                url=url,
                job_id=job_id,
                db_name=db_name,
                api_key=cf.param_info.param_token,
                timeout=30,
            ).json()
            assert response["code"] == 0, response
            last_data = response["data"]
            returned_job_id = last_data.get("jobId")
            assert returned_job_id is not None and str(returned_job_id) == str(job_id), (
                f"Import progress job ID mismatch: requested={job_id}, returned={returned_job_id}"
            )
            if last_data["state"] != last_state:
                last_state = last_data["state"]
                log.info(f"Import job_id={job_id}, state={last_state}")
                if last_state == "Failed":
                    log.error(f"Import job_id={job_id}, reason={last_data.get('reason', '')}")
            if last_state in (expected_state, "Completed", "Failed"):
                return last_data
            time.sleep(1)
        pytest.fail(f"Import {job_id} did not reach {expected_state} within {timeout}s: {last_data}")

    def _definitions(self, client, name):
        indexes = {}
        for index in self.list_indexes(client, name)[0]:
            detail = self.describe_index(client, name, index)[0]
            indexes[index] = {
                k: v
                for k, v in detail.items()
                if k not in {"state", "indexed_rows", "total_rows", "pending_index_rows"}
            }
        return {
            "collection": self.describe_collection(client, name)[0],
            "partitions": sorted(self.list_partitions(client, name)[0]),
            "indexes": indexes,
        }

    def _assert_rows(self, client, name, expected, filter_expr="id >= 0", partition_names=None):
        scope = {} if partition_names is None else {"partition_names": partition_names}
        deadline = time.monotonic() + 120
        while True:
            rows = self.query(
                client,
                name,
                filter=filter_expr,
                output_fields=FIELDS,
                limit=len(expected) + 1,
                consistency_level="Strong",
                timeout=30,
                **scope,
            )[0]
            if len(rows) >= len(expected) or time.monotonic() >= deadline:
                break
            time.sleep(1)
        assert len(rows) == len(expected), (len(rows), len(expected))
        actual = {row["id"]: row for row in rows}
        assert len(actual) == len(rows) and actual.keys() == expected.keys()
        for pk, truth in expected.items():
            for field in FIELDS[:-1]:
                assert actual[pk][field] == truth[field], (pk, field, actual[pk][field], truth[field])
            # This fixture uses binary-exact float32 values, so exact comparison is intentional.
            np.testing.assert_array_equal(actual[pk]["vec"], truth["vec"], err_msg=f"PK={pk}")
        count = self.query(
            client,
            name,
            filter="",
            output_fields=["count(*)"],
            consistency_level="Strong",
            timeout=30,
            **scope,
        )[0][0]["count(*)"]
        assert count == len(expected), count

    def _assert_search(self, client, name, expected):
        queries = [expected[pk]["vec"] for pk in (0, 63, 127, 10000)]
        results = self.search(
            client,
            name,
            data=queries,
            anns_field="vec",
            limit=5,
            output_fields=["source_uid"],
            search_params={"metric_type": "L2"},
            consistency_level="Strong",
        )[0]
        assert len(results) == len(queries)
        for vector, hits in zip(queries, results):
            distances = {
                pk: float(np.sum((np.array(row["vec"], dtype=np.float64) - vector) ** 2))
                for pk, row in expected.items()
            }
            threshold = sorted(distances.values())[4]
            strict = {pk for pk, distance in distances.items() if distance < threshold}
            allowed = {pk for pk, distance in distances.items() if distance <= threshold}
            ids = {hit["id"] for hit in hits}
            assert len(hits) == len(ids) == 5 and strict <= ids <= allowed
            # Equal-distance boundary ties may return either eligible PK.
            for hit in hits:
                assert hit["entity"]["source_uid"] == expected[hit["id"]]["source_uid"]
                assert hit["distance"] == pytest.approx(distances[hit["id"]], rel=1e-5, abs=1e-6)
            assert [hit["distance"] for hit in hits] == sorted(hit["distance"] for hit in hits)


# Additional admission controls with real external tables and self-contained fixtures.


class TestSnapshotImportBoundaries(SnapshotBatchBase):
    @pytest.mark.tags(CaseLabel.L2)
    def test_batch_er03_real_external_collection(self, batch, minio_host, minio_bucket):
        """
        target: SI-ER-03, a real external collection snapshot is not an Import source
        method: 1. create snapshot-backed external collection 2. refresh/query 3. snapshot and reject Import
        expected: rejected at job creation without a job ID; target sentinel and producer rows unchanged
        """
        source = batch.create("source")
        rows = plain_rows(range(32))
        batch.client.insert(source, rows)
        batch.client.flush(source)
        uri = batch.snapshot(source)
        cfg = get_minio_config(minio_host, minio_bucket)
        external = batch.name + "_external"
        schema = batch.client.create_schema(
            auto_id=False,
            enable_dynamic_field=False,
            external_source=uri,
            external_spec=build_external_spec(cfg, fmt="milvus-table"),
        )
        schema.add_field("id", DataType.INT64, is_primary=True, external_field="id")
        schema.add_field("vec", DataType.FLOAT_VECTOR, dim=16, external_field="vec")
        schema.add_field("marker", DataType.INT64, external_field="marker")
        batch.collections.append(external)
        batch.client.create_collection(external, schema=schema, shards_num=1, consistency_level="Strong")
        indexes = batch.client.prepare_index_params()
        indexes.add_index("vec", index_type="FLAT", metric_type="L2")
        batch.client.create_index(external, indexes)
        info = batch.client.describe_collection(external)
        assert info["external_source"] == uri
        refresh = batch.client.refresh_external_collection(external)
        deadline = time.monotonic() + 180
        while time.monotonic() < deadline:
            state = batch.client.get_refresh_external_collection_progress(refresh)
            value = state.get("state") if isinstance(state, dict) else state.state
            if value in ("RefreshCompleted", "RefreshFailed"):
                break
            time.sleep(1)
        assert value == "RefreshCompleted", value
        batch.assert_rows(external, rows)
        foreign_snapshot = batch.snapshot(external)
        target = batch.create("target")
        batch.client.insert(target, plain_rows([-1]))
        batch.import_rejected(
            target,
            foreign_snapshot,
            label="SI-ER-03/real_external",
            failure=("create", r"external collection snapshots cannot be used as import sources"),
        )
        batch.reload_assert(target, plain_rows([-1]))
        batch.assert_rows(source, rows)

    @pytest.mark.tags(CaseLabel.L2)
    def test_batch_er03_compatible_future_ocf(self, batch):
        """
        target: SI-ER-03, compatible future OCF version is not incorrectly treated as unsupported
        method: 1. export OCF fixture 2. change only format identifier 3. inspect with Python 4. Import/reload
        expected: Python reads the descriptor inventory and Milvus imports all 32 exact rows
        """
        source, target = batch.create("source"), batch.create("target")
        rows = plain_rows(range(32))
        batch.client.insert(source, rows)
        batch.client.flush(source)
        uri = batch.snapshot(source, "self_contained")
        metadata = batch.metadata(uri)
        assert int(metadata["format_version"]) >= 6
        future_version = 999
        metadata["format_version"] = future_version
        key = urlsplit(uri).path.split("/" + batch.bucket + "/", 1)[1]
        batch.put(key, metadata)
        captured, segments, _, deleted = read_snapshot_inventory(batch.store, batch.bucket, uri, "self_contained")
        assert captured["format_version"] == future_version
        assert sum(segment["num_of_rows"] for segment in segments) == len(rows)
        assert not deleted
        batch.import_ok(target, uri, len(rows), label="SI-ER-03/future_OCF")
        batch.reload_assert(target, rows)

    @pytest.mark.tags(CaseLabel.L2)
    def test_batch_sec03_cmke_text_admission(self, batch):
        """
        target: SI-SEC-03, encrypted-source metadata with TEXT is rejected at admission
        method: 1. private exported TEXT fixture 2. declare EZ identity and matching key 3. require TEXT-specific rejection
        expected: nonzero create code/no job and TEXT-specific reason; synthetic fixture does not prove actual KMS
        """
        extra = [("text", DataType.TEXT, {})]
        source, target = batch.create("source", extra), batch.create("target", extra)
        rows = [{**row, "text": "private"} for row in plain_rows(range(32))]
        batch.client.insert(source, rows)
        batch.client.flush(source)
        uri = batch.snapshot(source, "self_contained")
        metadata = batch.metadata(uri)
        metadata["collection"]["schema"].setdefault("properties", []).append({"key": "cipher.ezID", "value": "42"})
        key = urlsplit(uri).path.split("/" + batch.bucket + "/", 1)[1]
        batch.put(key, metadata)
        base, version = next(iter(snapshot_manifest_versions(metadata).values()))
        base = _snapshot_read_path(base, metadata, key, batch.bucket, "self_contained")
        physical_manifest = base + f"/_metadata/manifest-{version}.avro"
        assert physical_manifest.startswith(batch.prefix)
        assert batch.store.stat_object(batch.bucket, physical_manifest).size > 0
        batch.store.remove_object(batch.bucket, physical_manifest)
        sentinel = [{**row, "text": "sentinel"} for row in plain_rows([-1])]
        batch.client.insert(target, sentinel)
        response = batch.request(
            target,
            uri,
            options={
                "backup": "true",
                "source_type": "snapshot",
                "auto_commit": "true",
                "ezk": base64.b64encode(b'{"ez_id":42}').decode(),
            },
            label="SI-SEC-03/CMEK_TEXT_admission",
        )
        assert response["code"] != 0 and not response.get("data", {}).get("jobId"), response
        assert "does not support TEXT/LOB" in response["message"], response
        batch.record("admission_only", real_encrypted_data=False, kms_tested=False, expected_guard="CMEK+TEXT")
        batch.reload_assert(target, sentinel)


# SI-ER-01..04 static public request and private snapshot corruption cases.

BASE_OPTIONS = {"backup": "true", "source_type": "snapshot", "auto_commit": "true", "timeout": "60s"}
OPTION_ERRORS = {
    "missing_backup": ("backup", None),
    "backup_false": ("backup", "false"),
    "unknown_source": ("source_type", "not-a-source"),
    "storage_version": ("storage_version", "3"),
    "l0_import": ("l0_import", "true"),
    "source_partition": ("source_partition_name", "_default"),
    "reserved_uri": ("_snapshot_source_uri", "internal"),
    "reserved_layout": ("_snapshot_layout", "referenced"),
    "bad_timestamp": ("start_ts", "not-a-timestamp"),
    "reverse_range": ("start_ts", "18446744073709551615"),
}
FILE_ERRORS = ("empty_files", "two_entries", "two_uris", "empty_uri", "segment_manifest")
REQUEST_FAILURES = {
    "missing_backup": ("create", r"source_type=snapshot requires backup=true"),
    "backup_false": ("create", r"source_type=snapshot requires backup=true"),
    "unknown_source": ("create", r"unsupported source_type: not-a-source"),
    "storage_version": ("create", r"storage_version must not be specified with source_type=snapshot"),
    "l0_import": ("create", r"source_type=snapshot does not support l0_import=true"),
    "source_partition": (
        "create",
        r"source_partition_name is not supported; snapshot import reads all source partitions",
    ),
    "reserved_uri": ("create", r"_snapshot_source_uri is reserved for internal use"),
    "reserved_layout": ("create", r"_snapshot_layout is reserved for internal use"),
    "bad_timestamp": ("job", r"parse start_ts failed, value=not-a-timestamp.*invalid syntax"),
    "reverse_range": ("job", r"start_ts shouldn't be larger than end_ts"),
    "empty_files": ("create", r"^import request is empty: invalid parameter"),
    "two_entries": ("create", r"snapshot-source import requires exactly one snapshot metadata path"),
    "two_uris": ("create", r"snapshot-source import requires exactly one snapshot metadata path"),
    "empty_uri": ("create", r"foreign_uri is empty"),
    "segment_manifest": (
        "create",
        r"restore metadata URI must end with snapshots/\{collectionID\}/metadata/\{snapshotID\}\.json",
    ),
}
CORRUPT_OBJECT_BYTES = b"deliberately corrupt private test object"
OBJECT_FAILURES = {
    "missing_metadata": ("create", r"failed to read metadata file.*key not found"),
    "corrupt_metadata": ("create", r"failed to read metadata file.*failed to parse metadata JSON"),
    "missing_descriptor": ("job", r"failed to read manifest file.*key not found"),
    "corrupt_descriptor": ("job", r"failed to read manifest file.*invalid snapshot segment manifest"),
    "escape_descriptor": ("create", r"outside (?:snapshot|source) root|invalid snapshot object path"),
    "foreign_descriptor": ("create", r"outside snapshot root|does not match configured bucket"),
    "missing_physical_manifest": (
        "job",
        r"(?:File not found.*(?:Path does not exist|No such file or directory)|"
        r"(?:AwsErrorNotFound|RESOURCE_NOT_FOUND|NO_SUCH_KEY|NoSuchKey).*loon FFI permanent error)",
    ),
    "corrupt_physical_manifest": (
        "job",
        r"(?:Failed to deserialize Manifest.*(?:Invalid MILV magic|Invalid Avro)|"
        rf"Failed to read the complete file,\s*expected size=\d+,\s*actual size={len(CORRUPT_OBJECT_BYTES)}\b"
        r".*loon FFI permanent error)",
    ),
    "missing_data": (
        "job",
        r"failed to get reader stream.*(?:RESOURCE_NOT_FOUND|NO_SUCH_KEY|NoSuchKey|Path does not exist)",
    ),
    "corrupt_data": (
        "job",
        r"failed to get reader stream.*(?:Parquet magic bytes not found|Malformed file, invalid magic bytes|"
        rf"Failed to open vortex file:.*Read size mismatch, expected size=\d+, actual size={len(CORRUPT_OBJECT_BYTES)}\b)",
    ),
    "missing_l0": ("job", r"Error making file reader with path.*(?:Path does not exist|No such file or directory)"),
    "corrupt_l0": ("job", r"Error making file reader with path.*Parquet magic bytes not found"),
    "missing_lob": ("job", r"snapshot LOB does not exist"),
    "corrupt_lob": ("job", r"failed to read TEXT-decoded segment batch.*Malformed file, invalid magic bytes"),
}
PARTITION_MAPPING_MAX_BYTES = 64 * 1024
MAPPING_CREATE_FAILURES = {
    "missing_A": r"partition_mapping must cover every source snapshot partition",
    "missing_empty": r"partition_mapping must cover every source snapshot partition",
    "unknown_source": r"partition_mapping source partition Unknown does not exist in the snapshot",
    "unknown_target": r"partition not found\[partition=Unknown\]",
    "empty_source": r"partition_mapping requires nonempty source and target names",
    "empty_target": r"partition_mapping requires nonempty source and target names",
    "non_string": r"partition_mapping requires nonempty source and target names",
    "invalid_json": r"partition_mapping contains an invalid source name",
    "duplicate_key": r"duplicate source partition in partition_mapping: A\b",
    "oversized_utf8": r"partition_mapping must be at most 64 KiB",
    "partition_conflict": r"partition_mapping cannot be combined with partition_name or a partition-key target collection",
    "partition_key": r"partition_mapping cannot be combined with partition_name or a partition-key target collection",
    "missing_collection": r"collection not found(?:\[database={db}\])?\[collection={collection}\]",
}


ER03_SOURCE_FAILURES = {
    "unknown_layout": ("create", r"unsupported snapshot layout: 99\b"),
    "invalid_format": ("create", r"invalid snapshot format version: -1\b"),
    "missing_schema": ("create", r"snapshot source schema is missing"),
    "no_data": ("job", r"snapshot contains no data segments"),
    "empty_snapshot": ("job", r"snapshot contains no data segments"),
    "l0_only": ("job", r"snapshot contains no data segments"),
}


def _capture_source_with_l0(batch, rows, deleted):
    """Capture a referenced snapshot containing the requested rows and L0 deletes."""
    for attempt in range(1, 4):
        source = batch.create(f"source_l0_{attempt}", properties={"collection.autocompaction.enabled": "false"})
        source_id = batch.client.describe_collection(source)["collection_id"]
        assert batch.client.insert(source, deepcopy(rows))["insert_count"] == len(rows)
        batch.client.flush(source)
        assert batch.client.delete(source, ids=sorted(deleted))["delete_count"] == len(deleted)
        uri = batch.snapshot(source)
        _, snapshot = batch.snapshots[-1]
        _, segments, _, captured = read_snapshot_inventory(batch.store, batch.bucket, uri, allow_empty=True)
        count = sum(s["num_of_rows"] for s in segments if s["segment_level"] != 1)
        assert count <= len(rows) and captured <= deleted, (count, captured)
        evidence = (
            f"{batch.node} L0 fixture attempt={attempt}, source_id={source_id}, "
            f"raw_rows={count}/{len(rows)}, deletes={sorted(captured)}"
        )
        if count == len(rows) and captured == deleted:
            log.info(f"{evidence}, captured")
            return source, uri
        log.warning(f"{evidence}, incomplete")
        batch.client.drop_snapshot(snapshot, source, db_name=batch.db)
        batch.client.drop_collection(source)
        assert not batch.client.has_collection(source)
    pytest.fail(f"{evidence}. L0 fixture preparation failed; Import was not submitted")


class TestSnapshotImportErrors(SnapshotBatchBase):
    @staticmethod
    def _source(batch, partitions=()):
        source = batch.create("source", partitions=partitions)
        rows = plain_rows(range(32))
        if partitions:
            batch.client.insert(source, rows[:16], partition_name="A")
            batch.client.insert(source, rows[16:], partition_name="B")
        else:
            batch.client.insert(source, rows)
        batch.client.flush(source)
        uri = batch.snapshot(source)
        return source, uri, rows

    @staticmethod
    def _source_with_l0(batch):
        """Export the verified L0 fixture to the default bucket for error tests."""
        rows = plain_rows(range(32))
        deleted = set(range(8))
        source, uri = _capture_source_with_l0(batch, rows, deleted)
        uri = batch.export(source, batch.snapshots[-1][1], uri)
        _, segments, _, exported = read_snapshot_inventory(batch.store, batch.bucket, uri, "self_contained")
        assert sum(s["num_of_rows"] for s in segments if s["segment_level"] != 1) == len(rows)
        assert exported == deleted
        return source, uri

    @staticmethod
    def _target(batch, suffix="target", partitions=()):
        target = batch.create(suffix, partitions=partitions)
        batch.client.insert(target, plain_rows([-1]))
        batch.client.flush(target)
        return target

    @staticmethod
    def _unchanged(batch, target, before):
        batch.reload_assert(target, plain_rows([-1]))
        assert batch.client.describe_collection(target) == before

    @staticmethod
    def _bucket_relative_key(batch, uri):
        bucket, key = unquote(urlsplit(uri).path.lstrip("/")).split("/", 1)
        assert bucket == batch.bucket
        return key

    @pytest.mark.tags(CaseLabel.L1)
    def test_batch_er01_import_bucket_relative_key(self, batch):
        """
        target: SI-ER-01, a bucket-relative metadata key uses instance storage
        method: Import 32 snapshot rows using only the object key, then reload
        expected: Completed/32; exact 33 rows including the target sentinel
        """
        _, uri, rows = self._source(batch)
        target = self._target(batch)
        key = self._bucket_relative_key(batch, uri)
        batch.import_ok(target, key, len(rows), options=BASE_OPTIONS, label="SI-ER-01/bare_key")
        batch.reload_assert(target, plain_rows([-1]) + rows)

    @pytest.mark.tags(CaseLabel.L1)
    def test_batch_er01_rejects_bucket_relative_key_with_external_spec(self, batch, minio_host, minio_bucket):
        """
        target: SI-ER-01, explicit external storage requires a complete metadata URI
        method: submit a real snapshot key with a well-formed external_spec
        expected: creation rejected for the missing URI authority; no job and no target changes
        """
        _, uri, _ = self._source(batch)
        target = self._target(batch)
        before = batch.client.describe_collection(target)
        key = self._bucket_relative_key(batch, uri)
        config = get_minio_config(minio_host, minio_bucket)
        batch.secret_tokens.extend([config["access_key"], config["secret_key"]])
        options = {**BASE_OPTIONS, "external_spec": build_external_spec(config, fmt="milvus-table")}
        response = batch.request(target, key, options=options, label="SI-ER-01/bare_key_with_external_spec")

        assert response["code"] != 0, batch.redact(response)
        assert not (response.get("data") or {}).get("jobId"), batch.redact(response)
        assert "snapshot-source import with external_spec requires a complete metadata URI" in response.get(
            "message", ""
        ), batch.redact(response)
        self._unchanged(batch, target, before)

    @pytest.mark.tags(CaseLabel.L2)
    def test_batch_er01_valid_control(self, batch):
        """
        target: SI-ER-01, known-good request remains valid before/after negative variants
        method: snapshot 32 rows and Import to sentinel target; compare/reload
        expected: Completed/32, exact 33 rows
        """
        _, uri, rows = self._source(batch)
        target = self._target(batch)
        batch.import_ok(target, uri, 32, label="SI-ER-01/control")
        batch.reload_assert(target, plain_rows([-1]) + rows)

    @pytest.mark.tags(CaseLabel.L2)
    def test_batch_er02_valid_mapping_control(self, batch):
        """
        target: SI-ER-02, accept a complete partition mapping of exactly 64 KiB
        method: 1. Import A/B/C/Empty source using complete mapping 2. verify exact partition PKs/reload
        expected: 32 source rows plus sentinel, X/Y contain their mapped source rows
        """
        _, uri, rows = self._source(batch, partitions=["A", "B", "C", "Empty"])
        target = self._target(batch, partitions=["X", "Y", "Z"])
        mapping = {"_default": "_default", "A": "X", "B": "Y", "C": "Z", "Empty": "Z"}
        raw = json.dumps(mapping).ljust(PARTITION_MAPPING_MAX_BYTES)
        assert len(raw.encode("utf-8")) == PARTITION_MAPPING_MAX_BYTES
        batch.import_ok(target, uri, 32, {**BASE_OPTIONS, "partition_mapping": raw}, label="SI-ER-02/control")
        batch.reload_assert(target, plain_rows([-1]) + rows)
        for name, expected in (("X", set(range(16))), ("Y", set(range(16, 32))), ("Z", set())):
            actual = batch.client.query(target, filter="", partition_names=[name], output_fields=["id"], limit=33)
            assert {row["id"] for row in actual} == expected and len(actual) == len(expected)

    @pytest.mark.tags(CaseLabel.L2)
    @pytest.mark.parametrize("variant", [*OPTION_ERRORS, *FILE_ERRORS])
    def test_batch_er01_invalid_request(self, batch, variant):
        """
        target: SI-ER-01, invalid options/file cardinality/source URI cannot silently import
        method: change one known-good request field; require rejection/Failed; check sentinel/schema/reload
        expected: stage and failure match the altered input; target stays unchanged
        """
        source, uri, rows = self._source(batch)
        target = self._target(batch)
        before = batch.client.describe_collection(target)
        options, files = deepcopy(BASE_OPTIONS), None
        if variant in OPTION_ERRORS:
            key, value = OPTION_ERRORS[variant]
            if value is None:
                options.pop(key)
            else:
                options[key] = value
            if variant == "reverse_range":
                options["start_ts"] = str(1700000001000 << 18)
                options["end_ts"] = str(1700000000000 << 18)
        else:
            metadata = batch.metadata(uri)
            files = {
                "empty_files": [],
                "two_entries": [[uri], [uri]],
                "two_uris": [[uri, uri]],
                "empty_uri": [[""]],
                "segment_manifest": [
                    [urlsplit(uri)._replace(path=f"/{batch.bucket}/{metadata['manifest_list'][0]}").geturl()]
                ],
            }[variant]
        batch.import_rejected(
            target, uri, options=options, files=files, label="SI-ER-01/" + variant, failure=REQUEST_FAILURES[variant]
        )
        self._unchanged(batch, target, before)
        batch.assert_rows(source, rows)

    @pytest.mark.tags(CaseLabel.L2)
    @pytest.mark.parametrize("variant", MAPPING_CREATE_FAILURES)
    def test_batch_er02_invalid_mapping(self, batch, variant):
        """
        target: SI-ER-02, reject incomplete/malformed/conflicting routing without partial data
        method: capture A/B/C/Empty source; alter one mapping condition; check target schema/partitions/sentinel
        expected: create rejects with the specific reason and no job ID; partitions and data stay intact
        """
        source, uri, rows = self._source(batch, partitions=["A", "B", "C", "Empty"])
        target = self._target(batch, partitions=["X", "Y", "Z"])
        before = batch.client.describe_collection(target)
        partitions = sorted(batch.client.list_partitions(target))
        mapping = {"_default": "_default", "A": "X", "B": "Y", "C": "Z", "Empty": "Z"}
        partition = None
        reason = MAPPING_CREATE_FAILURES[variant]
        if variant == "missing_A":
            mapping.pop("A")
        elif variant == "missing_empty":
            mapping.pop("Empty")
        elif variant == "unknown_source":
            mapping["Unknown"] = mapping.pop("A")
        elif variant == "unknown_target":
            mapping["A"] = "Unknown"
        elif variant == "empty_source":
            mapping[""] = "X"
        elif variant == "empty_target":
            mapping["A"] = ""
        elif variant == "non_string":
            mapping["A"] = 1
        elif variant == "partition_conflict":
            partition = "X"
        elif variant == "missing_collection":
            missing = target + "_absent"
            batch.collections.append(missing)
            batch.import_rejected(
                missing,
                uri,
                options={**BASE_OPTIONS, "partition_mapping": json.dumps(mapping)},
                label="SI-ER-02/" + variant,
                failure=("create", reason.format(db=re.escape(batch.db), collection=re.escape(missing))),
            )
            assert not batch.client.has_collection(missing)
            self._unchanged(batch, target, before)
            batch.assert_rows(source, rows)
            return
        elif variant == "partition_key":
            # Existing target uses a real partition key; Import cannot accept explicit mapping.
            schema = batch.client.create_schema(auto_id=False, enable_dynamic_field=False)
            schema.add_field("id", DataType.INT64, is_primary=True)
            schema.add_field("vec", DataType.FLOAT_VECTOR, dim=16)
            schema.add_field("marker", DataType.INT64, is_partition_key=True)
            keyed = target + "_keyed"
            batch.collections.append(keyed)
            index = batch.client.prepare_index_params()
            index.add_index("vec", index_type="FLAT", metric_type="L2")
            batch.client.create_collection(
                keyed, schema=schema, index_params=index, num_partitions=2, consistency_level="Strong"
            )
            batch.client.insert(keyed, plain_rows([-1]))
            keyed_before = batch.client.describe_collection(keyed)
            keyed_partitions = sorted(batch.client.list_partitions(keyed))
            mapping = dict.fromkeys(mapping, keyed_partitions[0])
            batch.import_rejected(
                keyed,
                uri,
                options={**BASE_OPTIONS, "partition_mapping": json.dumps(mapping)},
                label="SI-ER-02/" + variant,
                failure=("create", reason),
            )
            self._unchanged(batch, keyed, keyed_before)
            assert sorted(batch.client.list_partitions(keyed)) == keyed_partitions
            self._unchanged(batch, target, before)
            batch.assert_rows(source, rows)
            return
        raw = json.dumps(mapping, ensure_ascii=False)
        if variant == "invalid_json":
            raw = "{not json"
        elif variant == "duplicate_key":
            raw = raw[:-1] + ',"A":"Y"}'
        elif variant == "oversized_utf8":
            # Use valid JSON with fewer characters than the limit and more UTF-8 bytes.
            raw = json.dumps({**mapping, "A": "中"}, ensure_ascii=False).ljust(PARTITION_MAPPING_MAX_BYTES - 1)
            assert len(raw) == PARTITION_MAPPING_MAX_BYTES - 1
            assert len(raw.encode("utf-8")) == PARTITION_MAPPING_MAX_BYTES + 1
        batch.import_rejected(
            target,
            uri,
            options={**BASE_OPTIONS, "partition_mapping": raw},
            partition=partition,
            label="SI-ER-02/" + variant,
            failure=("create", reason),
        )
        self._unchanged(batch, target, before)
        assert sorted(batch.client.list_partitions(target)) == partitions
        batch.assert_rows(source, rows)

    @pytest.mark.tags(CaseLabel.L2)
    @pytest.mark.parametrize("variant", ER03_SOURCE_FAILURES)
    def test_batch_er03_unsupported_source(self, batch, variant):
        """
        target: SI-ER-03, invalid metadata and empty snapshot differ from deleted real data
        method: copy only private metadata or snapshot real empty source; require failure; preserve sentinel
        expected: unsupported metadata/input rejected, target unchanged
        """
        if variant == "l0_only":
            source, uri = self._source_with_l0(batch)
        else:
            source, uri, _ = self._source(batch)
            if variant == "empty_snapshot":
                empty = batch.create("empty_source")
                uri = batch.snapshot(empty)
            else:
                uri = batch.snapshot(source, "self_contained")
        if variant != "empty_snapshot":

            def mutate(metadata):
                if variant == "unknown_layout":
                    metadata["layout"] = 99
                elif variant == "invalid_format":
                    metadata["format_version"] = -1
                elif variant == "missing_schema":
                    metadata["collection"].pop("schema", None)
                elif variant == "l0_only":
                    key = urlsplit(uri).path.split("/" + batch.bucket + "/", 1)[1]
                    keep = []
                    ids = []
                    for descriptor in metadata["manifest_list"]:
                        path = _snapshot_read_path(descriptor, metadata, key, batch.bucket, "self_contained")
                        segment = _segment_header(
                            object_bytes(batch.store, batch.bucket, path), int(metadata["format_version"])
                        )
                        if segment["segment_level"] == 1:
                            keep.append(descriptor)
                            ids.append(str(segment["segment_id"]))
                    assert keep, "Real L0-only input unavailable"
                    metadata["manifest_list"], metadata["segment_ids"] = keep, ids
                    metadata["storagev2_manifest_list"] = []
                else:
                    metadata["manifest_list"] = []
                    metadata["segment_ids"] = []
                    metadata["storagev2_manifest_list"] = []

            metadata = batch.metadata(uri)
            mutate(metadata)
            key = urlsplit(uri).path.split("/" + batch.bucket + "/", 1)[1]
            batch.put(key, metadata)
        target = self._target(batch)
        before = batch.client.describe_collection(target)
        batch.import_rejected(
            target,
            uri,
            label="SI-ER-03/" + variant,
            failure=ER03_SOURCE_FAILURES[variant],
        )
        self._unchanged(batch, target, before)
        batch.assert_rows(source, plain_rows(range(8, 32) if variant == "l0_only" else range(32)))

    @pytest.fixture
    def snapshot_boundary_bucket(self, batch, variant, minio_host, minio_bucket, tmp_path):
        if variant != "foreign_descriptor":
            yield None
            return
        cfg = get_minio_config(minio_host, minio_bucket)
        with external_snapshot_bucket(cfg, tmp_path, lambda: bool(batch.jobs or batch.uncertain)) as foreign:
            yield foreign

    @pytest.mark.tags(CaseLabel.L2)
    @pytest.mark.parametrize(
        "variant",
        [
            "missing_metadata",
            "corrupt_metadata",
            "missing_descriptor",
            "corrupt_descriptor",
            "missing_data",
            "corrupt_data",
            "escape_descriptor",
            "foreign_descriptor",
            "missing_physical_manifest",
            "corrupt_physical_manifest",
            "missing_l0",
            "corrupt_l0",
            "missing_lob",
            "corrupt_lob",
            "unprojected_lob",
        ],
    )
    def test_batch_er04_static_object_fault(self, batch, variant, snapshot_boundary_bucket):
        """
        target: SI-ER-04, missing/corrupt private bundle objects never become empty success
        method: export self-contained copy; damage one required object before Import; check unchanged sentinel
        expected: rejection/Failed; no writes outside private bundle or source mutation
        """
        extra = [("text", DataType.TEXT, {})] if "lob" in variant else []
        rows = plain_rows(range(32))
        if variant.endswith("_l0"):
            source, uri = self._source_with_l0(batch)
        else:
            source = batch.create("source", extra, properties={"collection.autocompaction.enabled": "false"})
            if extra:
                for row in rows:
                    row["text"] = "长文本🙂" * 20000 if row["id"] == 1 else "small"
            batch.client.insert(source, deepcopy(rows))
            batch.client.flush(source)
            uri = batch.snapshot(source, "self_contained")
        metadata = batch.metadata(uri)
        key = urlsplit(uri).path.split("/" + batch.bucket + "/", 1)[1]
        root = key.rsplit("/snapshots/", 1)[0]
        descriptor = _snapshot_read_path(metadata["manifest_list"][0], metadata, key, batch.bucket, "self_contained")
        assert descriptor.startswith(batch.prefix)
        if variant.endswith("physical_manifest"):
            base, version = next(iter(snapshot_manifest_versions(metadata).values()))
            base = _snapshot_read_path(base, metadata, key, batch.bucket, "self_contained")
            damaged = base + f"/_metadata/manifest-{version}.avro"
        elif variant.endswith("l0"):
            paths = []
            for item in metadata["manifest_list"]:
                path = _snapshot_read_path(item, metadata, key, batch.bucket, "self_contained")
                segment = _segment_header(
                    object_bytes(batch.store, batch.bucket, path), int(metadata["format_version"]), include_logs=True
                )
                if segment["segment_level"] == 1:
                    for field in segment["deltalog_files"]:
                        for entry in field["binlogs"]:
                            paths.append(
                                _snapshot_read_path(entry["log_path"], metadata, key, batch.bucket, "self_contained")
                            )
            assert paths, "Actual L0 dependency unavailable"
            damaged = paths[0]
        elif "lob" in variant:
            base, version = next(iter(snapshot_manifest_versions(metadata).values()))
            base = _snapshot_read_path(base, metadata, key, batch.bucket, "self_contained")
            manifest = avro_manifest(batch.store, batch.bucket, base, version)
            assert manifest.get("lob_files"), "Actual LOB dependency unavailable"
            path = manifest["lob_files"][0]["path"]
            lob_root = base.rsplit("/", 1)[0] + "/lobs/"
            damaged = path if path.startswith(lob_root) else lob_root + path
        elif variant.endswith("metadata"):
            damaged = key
        elif variant.endswith("descriptor") and variant not in ("escape_descriptor", "foreign_descriptor"):
            damaged = descriptor
        elif variant.endswith("data"):
            base, version = next(iter(snapshot_manifest_versions(metadata).values()))
            base = _snapshot_read_path(base, metadata, key, batch.bucket, "self_contained")
            manifest = avro_manifest(batch.store, batch.bucket, base, version)
            files = [file for group in manifest["column_groups"] for file in group["files"]]
            assert files
            damaged = _data_key(base, files[0]["path"])
            assert batch.store.stat_object(batch.bucket, damaged).size > 0
        else:
            # Both forbidden destinations exist and contain a valid descriptor.
            # A missing-object failure must never satisfy a boundary test.
            descriptor_bytes = object_bytes(batch.store, batch.bucket, descriptor)
            if variant == "escape_descriptor":
                outside_key = batch.prefix + "outside-descriptor.avro"
                assert not outside_key.startswith(root + "/")
                batch.put(outside_key, descriptor_bytes)
                assert object_bytes(batch.store, batch.bucket, outside_key) == descriptor_bytes
                forbidden_path = outside_key
            else:
                foreign = snapshot_boundary_bucket
                outside_key = foreign.prefix + "foreign-descriptor.avro"
                batch_payload = io.BytesIO(descriptor_bytes)
                foreign.store.put_object(foreign.bucket, outside_key, batch_payload, len(descriptor_bytes))
                assert object_bytes(foreign.store, foreign.bucket, outside_key) == descriptor_bytes
                forbidden_path = f"s3://{foreign.bucket}/{outside_key}"
            metadata["manifest_list"][0] = forbidden_path
            batch.put(key, metadata)
            batch.record("forbidden_descriptor_exists", variant=variant, path=forbidden_path)
            damaged = None
        if damaged:
            assert damaged.startswith(batch.prefix)
            assert batch.store.stat_object(batch.bucket, damaged).size > 0
            if variant.startswith("missing") or variant == "unprojected_lob":
                batch.store.remove_object(batch.bucket, damaged)
            else:
                batch.put(damaged, CORRUPT_OBJECT_BYTES)
        if variant == "unprojected_lob":
            target = self._target(batch)
            batch.import_ok(target, uri, 32, label="SI-ER-04/unprojected_LOB_control")
            batch.reload_assert(target, plain_rows([-1, *range(32)]))
            batch.assert_rows(source, rows)
            return
        if extra:
            target = batch.create("target", extra)
            sentinel = plain_rows([-1])
            sentinel[0]["text"] = "sentinel"
            batch.client.insert(target, sentinel)
        else:
            target = self._target(batch)
            sentinel = plain_rows([-1])
        before = batch.client.describe_collection(target)
        stage, pattern = OBJECT_FAILURES[variant]
        if variant in (
            "missing_metadata",
            "missing_descriptor",
            "corrupt_descriptor",
            "missing_l0",
            "corrupt_l0",
            "missing_lob",
        ):
            pattern = rf"(?=[\s\S]*{re.escape(damaged)})[\s\S]*{pattern}"
        elif variant in ("missing_physical_manifest", "missing_data", "corrupt_data", "corrupt_lob"):
            # Loon names the source segment in these messages rather than its individual object.
            pattern = rf"(?=[\s\S]*{re.escape(base)})[\s\S]*{pattern}"
        batch.import_rejected(
            target,
            uri,
            label="SI-ER-04/" + variant,
            failure=(stage, pattern),
        )
        batch.reload_assert(target, sentinel)
        assert batch.client.describe_collection(target) == before
        batch.assert_rows(source, [row for row in rows if "l0" not in variant or row["id"] >= 8])


# Self-constructed physical legacy fixtures with positive readability and timestamp proofs.


class TestSnapshotImportLegacyAssets(SnapshotBatchBase):
    @pytest.mark.tags(CaseLabel.L2)
    def test_batch_er03_rejects_storage_v1(self, batch):
        """
        target: SI-ER-03, reject a readable Storage V1 snapshot
        method: verify the V1 fixture through ordinary backup Import, then submit it as a snapshot source
        expected: Storage V1 is rejected and the target sentinel survives reload
        """
        uri = self._legacy_source_uri(batch, version=1)
        target = batch.create("target")
        sentinel = plain_rows([-1])
        batch.client.insert(target, sentinel)
        batch.import_rejected(
            target,
            uri,
            label="SI-ER-03/real_storage_v1",
            reason=["snapshot-source import only supports StorageV2 and StorageV3 segments"],
        )
        batch.reload_assert(target, sentinel)

    @pytest.mark.tags(CaseLabel.L2)
    def test_batch_fn28_imports_storage_v2_into_storage_v3(self, batch):
        """
        target: SI-FN-28, import readable Storage V2 packed Parquet into Storage V3
        method: import a V2 snapshot into a V3 target with a preexisting row, then reload
        expected: 32 imported rows and one unchanged sentinel; all persisted target segments are V3
        """
        uri = self._legacy_source_uri(batch, version=2)
        target = batch.create("target", properties={"collection.autocompaction.enabled": "false"})
        sentinel = plain_rows([-1])
        batch.client.insert(target, sentinel)
        batch.client.flush(target)
        rows = plain_rows(range(32))
        batch.import_ok(target, uri, len(rows), label="SI-FN-28/storage_v2_to_v3")
        batch.reload_assert(target, sentinel + rows)
        segments = [s for s in batch.client.list_persistent_segments(target) if s.num_rows > 0]
        assert sum(s.num_rows for s in segments) == len(rows) + len(sentinel), segments
        assert {s.storage_version for s in segments} == {3}, segments

    def _legacy_source_uri(self, batch, version):
        fixture = build_legacy_storage_fixture(batch, version)
        uri = fixture["uri"]
        metadata = batch.metadata(uri)
        key = uri.split("/" + batch.bucket + "/", 1)[1]
        segments = [
            _segment_header(
                object_bytes(
                    batch.store,
                    batch.bucket,
                    _snapshot_read_path(path, metadata, key, batch.bucket, fixture.get("layout", "referenced")),
                ),
                int(metadata["format_version"]),
                include_logs=True,
            )
            for path in metadata["manifest_list"]
        ]
        data_segments = [segment for segment in segments if segment["num_of_rows"] > 0]
        assert {segment["storage_version"] for segment in data_segments} == {0 if version == 1 else 2}
        checksums = fixture.get("physical_file_checksums")
        assert isinstance(checksums, dict) and checksums, "Authentic data-file evidence required"
        dependencies = {
            _snapshot_read_path(entry["log_path"], metadata, key, batch.bucket, fixture.get("layout", "referenced"))
            for segment in segments
            if segment["num_of_rows"] > 0
            for field in segment.get("binlog_files", [])
            for entry in field["binlogs"]
        }
        assert dependencies and dependencies <= set(checksums), "Actual referenced data checksums missing"
        for path in dependencies:
            data = object_bytes(batch.store, batch.bucket, path)
            assert hashlib.sha256(data).hexdigest() == checksums[path]
            assert data[:4] == (b"\xbc\xfa\xff\x00" if version == 1 else b"PAR1"), "Not actual legacy data encoding"
        return uri


# Post-Import DML and compaction.


class TestSnapshotImportMutations(SnapshotBatchBase):
    @pytest.mark.tags(CaseLabel.L2)
    def test_batch_fn26_mutations_and_compaction(self, batch):
        """
        target: SI-FN-26, imported rows remain mutable through real compaction
        method: 1. Import 128+sentinel 2. delete/upsert/insert 3. verify compaction replaces loaded segments 4. reload
        expected: successful compaction of an imported segment; 129 exact rows after reload
        """
        source = batch.create("source")
        target = batch.create("target", properties={"collection.autocompaction.enabled": "false"})
        batch.client.insert(source, plain_rows(range(128)))
        batch.client.flush(source)
        batch.client.insert(target, plain_rows([-1]))
        uri = batch.snapshot(source)
        batch.import_ok(target, uri, 128, label="SI-FN-26")
        batch.assert_rows(target, plain_rows([-1, *range(128)]))
        captured = batch.snapshot(target, protect=0)
        metadata, segments, _, _ = read_snapshot_inventory(batch.store, batch.bucket, captured)
        imported_ids = {s["segment_id"] for s in segments if s["segment_level"] != 1 and s["num_of_rows"] == 128}
        assert imported_ids, "Missing exact imported input segment"
        snapshot_source, snapshot_name = batch.snapshots.pop()
        batch.client.drop_snapshot(snapshot_name, snapshot_source, db_name=batch.db)
        batch.client.delete(target, ids=list(range(16)))
        updates = plain_rows(range(16, 32), marker_offset=10000)
        for row in updates:
            row["vec"] = [2 + value for value in row["vec"]]
        batch.client.upsert(target, deepcopy(updates))
        batch.client.insert(target, plain_rows(range(128, 144)))
        batch.client.flush(target)
        expected = plain_rows([-1]) + updates + plain_rows(range(32, 144))
        batch.assert_rows(target, expected)
        loaded_before = {segment.segment_id for segment in batch.client.list_loaded_segments(target, timeout=30)}
        assert imported_ids <= loaded_before, (imported_ids, loaded_before)
        compact_id = batch.client.compact(target, timeout=30)
        assert compact_id > 0, f"No compaction tasks scheduled for {target}: {compact_id}"
        self.wait_for_compaction_ready(batch.client, compact_id, timeout=600)
        plans = batch.client.get_compaction_plans(compact_id, timeout=30).plans
        imported_outputs = [
            {"sources": list(plan.sources), "target": plan.target}
            for plan in plans
            if imported_ids.intersection(plan.sources) and plan.target > 0 and plan.target not in plan.sources
        ]
        assert imported_outputs, f"No compaction output for imported segments {imported_ids}: {plans}"
        consumed_ids = {source for plan in imported_outputs for source in plan["sources"]}
        output_ids = {plan["target"] for plan in imported_outputs} - consumed_ids
        assert output_ids, imported_outputs
        deadline = time.monotonic() + 300
        loaded_after = set()
        while time.monotonic() < deadline:
            loaded_after = {segment.segment_id for segment in batch.client.list_loaded_segments(target, timeout=30)}
            if output_ids <= loaded_after and loaded_after.isdisjoint(consumed_ids):
                break
            time.sleep(2)
        else:
            pytest.fail(
                f"Compaction {compact_id} did not switch loaded segments: "
                f"expected output={output_ids}, retired inputs={consumed_ids}, "
                f"loaded before={loaded_before}, loaded after={loaded_after}"
            )
        batch.record(
            "compaction",
            compact_id=compact_id,
            imported_ids=sorted(imported_ids),
            plans=imported_outputs,
            loaded_before=sorted(loaded_before),
            loaded_after=sorted(loaded_after),
        )
        batch.reload_assert(target, expected)
        assert (
            batch.client.query(target, filter="id in [0,1,2,3,4,5,6,7,8,9,10,11,12,13,14,15]", output_fields=["id"])
            == []
        )
        hits = batch.client.search(
            target, [updates[0]["vec"]], anns_field="vec", filter="id == 16", limit=1, output_fields=["marker"]
        )[0]
        assert len(hits) == 1 and hits[0]["id"] == 16 and hits[0]["entity"]["marker"] == 10016
        assert abs(hits[0]["distance"]) < 1e-6
        batch.assert_rows(source, plain_rows(range(128)))


# External source identity rejection, secret handling and plaintext EZK behavior.


class TestSnapshotImportSecurity(SnapshotBatchBase):
    @pytest.mark.tags(CaseLabel.L2)
    @pytest.mark.parametrize(
        "variant", ["no_spec", "bad_credentials", "deny_metadata", "deny_data", "deny_l0", "deny_lob"]
    )
    def test_batch_er05_external_identity(self, batch, variant, minio_host, minio_bucket, tmp_path):
        """
        target: SI-ER-05, request-scoped source identity must not fall back or ignore denied files
        method: export private bucket; change one permission/credential; require failure; restore control
        expected: failed target retains sentinel; restored fresh job imports exact survivors
        """
        cfg = get_minio_config(minio_host, minio_bucket)
        extra = [("text", DataType.TEXT, {})] if variant == "deny_lob" else []
        rows = plain_rows(range(32))
        deleted = set(range(8)) if variant == "deny_l0" else set()
        if deleted:
            source, uri = _capture_source_with_l0(batch, rows, deleted)
        else:
            source = batch.create("source", extra, properties={"collection.autocompaction.enabled": "false"})
            if extra:
                for row in rows:
                    row["text"] = "small" if row["id"] else "长文本🙂" * 20000
            batch.client.insert(source, deepcopy(rows))
            batch.client.flush(source)
            uri = batch.snapshot(source)
        with external_snapshot_bucket(cfg, tmp_path, lambda: bool(batch.jobs or batch.uncertain)) as external:
            spec = json.loads(external.read_spec)
            batch.secret_tokens.extend([spec["extfs"]["access_key_value"]])
            export_uri = foreign_export_uri(uri, external.bucket, external.prefix)
            batch.uncertain = True
            submit, export, batch.uncertain = export_snapshot(
                batch.url,
                source,
                batch.snapshots[-1][1],
                export_uri,
                batch.db,
                cf.param_info.param_token,
                external_spec=external.write_spec,
            )
            assert export, batch.redact(submit)
            exported = wait_for_snapshot_export(batch.url, export, batch.db, cf.param_info.param_token)
            batch.uncertain = False
            assert submit["code"] == 0, batch.redact(submit)
            assert exported["state"] == "ExportSnapshotCompleted"
            foreign_uri = exported["snapshotMetadataURI"]
            keys = [
                obj.object_name
                for obj in external.store.list_objects(external.bucket, prefix=external.prefix, recursive=True)
            ]
            metadata_key = urlsplit(foreign_uri).path.split("/" + external.bucket + "/", 1)[1]
            original_policy = json.loads((tmp_path / "source-readonly-policy.json").read_text())
            policy_name = "fn16-ro-" + external.bucket.removeprefix("snapshot-import-fn16-")
            admin = MinioAdmin(
                cfg["address"],
                StaticProvider(cfg["access_key"], cfg["secret_key"]),
                secure=cfg["secure"],
                http_client=urllib3.PoolManager(timeout=urllib3.Timeout(connect=10, read=30), retries=False),
            )
            if variant.startswith("deny_"):
                if variant == "deny_metadata":
                    denied = [metadata_key]
                elif variant == "deny_data":
                    denied = [key for key in keys if "/_data/" in key]
                elif variant == "deny_l0":
                    metadata, segments, _, exported_deletes = read_snapshot_inventory(
                        external.store, external.bucket, foreign_uri, "self_contained"
                    )
                    raw_rows = sum(s["num_of_rows"] for s in segments if s["segment_level"] != 1)
                    assert raw_rows == len(rows) and exported_deletes == deleted, (raw_rows, exported_deletes)
                    denied = sorted(
                        {
                            _snapshot_read_path(
                                entry["log_path"], metadata, metadata_key, external.bucket, "self_contained"
                            )
                            for segment in segments
                            if segment["segment_level"] == 1
                            for field in segment["deltalog_files"]
                            for entry in field["binlogs"]
                        }
                    )
                    batch.record("exported_l0", raw_rows=raw_rows, deleted_pks=sorted(exported_deletes), keys=denied)
                else:
                    denied = [key for key in keys if "/lobs/" in key]
                assert denied, "Denied object class missing from real exported fixture"
                policy = deepcopy(original_policy)
                policy["Statement"].append(
                    {
                        "Effect": "Deny",
                        "Action": ["s3:GetObject"],
                        "Resource": [f"arn:aws:s3:::{external.bucket}/{key}" for key in denied],
                    }
                )
                path = tmp_path / "deny-policy.json"
                path.write_text(json.dumps(policy))
                admin.policy_add(policy_name, str(path))
                # Verify policy propagation with the exact source identity before Import.
                deadline = time.monotonic() + 15
                for denied_key in denied:
                    assert external.store.stat_object(external.bucket, denied_key).size > 0
                    while True:
                        try:
                            object_bytes(external.reader, external.bucket, denied_key)
                        except S3Error as error:
                            assert error.code == "AccessDenied", error.code
                            break
                        assert time.monotonic() < deadline, "Source GET policy did not take effect"
                        time.sleep(0.5)
                batch.record("denied_objects", variant=variant, keys=denied, get_error="AccessDenied")
            options = {"backup": "true", "source_type": "snapshot", "auto_commit": "true", "timeout": "45s"}
            if variant != "no_spec":
                if variant == "bad_credentials":
                    bad = "canary_" + uuid4().hex
                    batch.secret_tokens.append(bad)
                    spec["extfs"]["access_key_value"] = bad
                options["external_spec"] = json.dumps(spec)
            target = batch.create("failed_target", extra)
            sentinel = plain_rows([-1])
            if extra:
                sentinel[0]["text"] = "sentinel"
            batch.client.insert(target, sentinel)
            batch.import_rejected(
                target,
                foreign_uri,
                options=options,
                label="SI-ER-05/" + variant,
                reason=(
                    ["must match instance storage", "does not match configured bucket"]
                    if variant == "no_spec"
                    else [
                        "AccessDenied",
                        "ACCESS_DENIED",
                        "Access Denied",
                        "permission denied",
                        "InvalidAccessKeyId",
                        "SignatureDoesNotMatch",
                        "request signature we calculated does not match",
                    ]
                ),
            )
            batch.reload_assert(target, sentinel)
            # Restore the same owned identity, then prove a new job succeeds.
            admin.policy_add(policy_name, str(tmp_path / "source-readonly-policy.json"))
            control = batch.create("valid_target", extra)
            expected = [row for row in rows if row["id"] not in deleted]
            batch.import_ok(
                control,
                foreign_uri,
                len(expected),
                {**options, "external_spec": str(external.read_spec)},
                label="SI-ER-05/restored",
            )
            batch.reload_assert(control, expected)

    @pytest.mark.tags(CaseLabel.L2)
    @pytest.mark.parametrize("layout", ["referenced", "self_contained"])
    @pytest.mark.parametrize("ezk", ["absent", "valid_unused", "malformed_unused"])
    def test_batch_sec03_plaintext_ignores_ezk(self, batch, layout, ezk, tmp_path):
        """
        target: SI-SEC-03, explicitly plaintext TEXT/LOB source ignores unused EZK
        method: use cipher.enabled=false private DB; prove LOB; Import both layouts with three EZK variants
        expected: all six jobs Complete with exact TEXT and reload; no encryption success claim
        """
        db = batch.name + "_db"
        batch.client.create_database(db, properties={"cipher.enabled": "false"})
        batch.client.use_database(db)
        batch.db = db
        try:
            properties = batch.client.describe_database(db).get("properties", {})
            assert str(properties.get("cipher.enabled", "false")).lower() == "false"
            assert "cipher.ezID" not in properties
            extra = [("text", DataType.TEXT, {})]
            source, target = batch.create("source", extra), batch.create("target", extra)
            rows = plain_rows(range(32))
            for row in rows:
                row["text"] = (
                    "长文本🙂" * 20000 if row["id"] == 1 else "" if row["id"] == 0 else f"short中文-{row['id']}"
                )
            batch.client.insert(source, deepcopy(rows))
            batch.client.flush(source)
            referenced = batch.snapshot(source)
            metadata = batch.metadata(referenced)
            assert not any(
                item["key"] == "cipher.ezID" for item in metadata["collection"]["schema"].get("properties", [])
            )
            lob_keys = []
            for base, version in snapshot_manifest_versions(metadata).values():
                manifest = avro_manifest(batch.store, batch.bucket, base, version)
                for item in manifest.get("lob_files", []):
                    key = item["path"]
                    if not key.startswith(base.rsplit("/", 1)[0] + "/lobs/"):
                        key = base.rsplit("/", 1)[0] + "/lobs/" + key
                    assert batch.store.stat_object(batch.bucket, key).size > 0
                    lob_keys.append(key)
            assert lob_keys, "TEXT fixture did not capture a real LOB"
            batch.record("plaintext_lob", database=db, cipher_enabled=False, lob_keys=lob_keys)
            uri = referenced if layout == "referenced" else batch.snapshot(source, layout)
            options = {"backup": "true", "source_type": "snapshot", "auto_commit": "true"}
            if ezk != "absent":
                options["ezk"] = base64.b64encode(b'{"ez_id":1}').decode() if ezk == "valid_unused" else "not-base64"
            batch.import_ok(target, uri, 32, options, label="SI-SEC-03/" + layout + "/" + ezk)
            batch.reload_assert(target, rows)
        finally:
            if not batch.jobs and not batch.uncertain:
                batch._cleanup()
                batch.collections.clear()
                batch.snapshots.clear()
                batch.client.use_database("default")
                batch.client.drop_database(db)

    @pytest.mark.tags(CaseLabel.L2)
    @pytest.mark.parametrize("layout", ["referenced", "self_contained"])
    @pytest.mark.parametrize("origin", ["ordinary", "imported"])
    def test_batch_cp02_legacy_descriptor_without_commit(self, batch, layout, origin):
        """
        target: SI-CP-02, genuine V2 descriptors omit commit timestamp and decode as zero
        method: 1. copy captured data 2. encode producer V2 descriptor 3. Import and reload
        expected: simple 32-row data retained; no commit field in fixture; real historical ambiguity unverified
        """
        rows = plain_rows(range(32))
        source = batch.create("source")
        batch.client.insert(source, rows)
        batch.client.flush(source)
        if origin == "imported":
            middle = batch.create("middle")
            batch.import_ok(middle, batch.snapshot(source), 32, label="SI-CP-02/prepare_imported")
            source = middle
        uri = batch.snapshot(source, layout)
        legacy, commits = copy_legacy_descriptors(batch, uri, layout)
        if origin == "imported":
            assert commits and all(value > 0 for value in commits)
        target = batch.create("target")
        batch.import_ok(target, legacy, 32, label="SI-CP-02/" + origin + "/" + layout)
        batch.reload_assert(target, rows)
        batch.record(
            "compatibility_limit",
            real_historical_fixture=False,
            ambiguous_delete_history="NotCovered",
            data_fidelity="KnownLimitation" if origin == "imported" else "simple_rows_verified",
        )


# SI-FN-20 ordinary vector Import, typed output and NULL-aware search.

VECTOR_TYPES = (
    DataType.FLOAT_VECTOR,
    DataType.FLOAT16_VECTOR,
    DataType.BFLOAT16_VECTOR,
    DataType.INT8_VECTOR,
    DataType.BINARY_VECTOR,
    DataType.SPARSE_FLOAT_VECTOR,
)


def vector_value(dtype, pk):
    if dtype == DataType.BINARY_VECTOR:
        return (
            bytes([0] * 16)
            if pk // 4 == 0
            else bytes([255] * 16)
            if pk // 4 == 1
            else bytes((pk * 13 + j * 17) % 256 for j in range(16))
        )
    if dtype == DataType.SPARSE_FLOAT_VECTOR:
        return {0: (pk + 1) / 32, pk + 1: (pk + 3) / 16, 100 + pk: 0.5}
    if dtype == DataType.INT8_VECTOR:
        return np.asarray(
            [[-128, -1, 0, 127][j % 4] if j < 4 else (pk * 7 + j) % 255 - 128 for j in range(16)], dtype=np.int8
        )
    values = [0.0] * 16 if pk == 1 else [(pk * 16 + j - 256) / 1003 for j in range(16)]
    if dtype == DataType.FLOAT16_VECTOR:
        return np.asarray(values, dtype=np.float16)
    if dtype == DataType.BFLOAT16_VECTOR:
        return np.asarray(values, dtype=ml_dtypes.bfloat16)
    return np.asarray(values, dtype=np.float32)


def decoded(dtype, value):
    if value is None:
        return None
    if dtype == DataType.SPARSE_FLOAT_VECTOR:
        return {int(key): float(weight) for key, weight in value.items()}
    if isinstance(value, (list, tuple)) and len(value) == 1 and isinstance(value[0], bytes):
        value = value[0]
    if dtype == DataType.BINARY_VECTOR:
        result = bytes(value)
        assert len(result) == 16
        return result
    precision = {
        DataType.FLOAT_VECTOR: np.float32,
        DataType.FLOAT16_VECTOR: np.float16,
        DataType.BFLOAT16_VECTOR: ml_dtypes.bfloat16,
        DataType.INT8_VECTOR: np.int8,
    }[dtype]
    if isinstance(value, bytes):
        result = np.frombuffer(value, dtype=precision).astype(np.float64)
    else:
        result = np.asarray(value).astype(np.float64)
    assert result.shape == (16,)
    return result


def distance(dtype, query, vector):
    if dtype == DataType.SPARSE_FLOAT_VECTOR:
        return sum(weight * vector.get(key, 0) for key, weight in query.items())
    if dtype == DataType.BINARY_VECTOR:
        return sum((a ^ b).bit_count() for a, b in zip(query, vector, strict=True))
    return float(np.sum((query - vector) ** 2))


class TestSnapshotImportVectors(SnapshotBatchBase):
    @pytest.mark.tags(CaseLabel.L2)
    @pytest.mark.parametrize("dtype", VECTOR_TYPES, ids=lambda dtype: dtype.name)
    def test_batch_fn20_vector_values(self, batch, dtype):
        """
        target: SI-FN-20, preserve six ordinary vector types and nullable vectors
        method: 1. insert encoded truth 2. Import 32 rows 3. verify values/search 4. reload and repeat
        expected: exact PK/value/NULL associations, valid search distances, and zero hits for NULL-only candidates
        """
        source = batch.create(
            "source",
            [
                (
                    "required",
                    dtype,
                    {}
                    if dtype == DataType.SPARSE_FLOAT_VECTOR
                    else {"dim": 128 if dtype == DataType.BINARY_VECTOR else 16},
                ),
                (
                    "optional",
                    dtype,
                    {
                        "nullable": True,
                        **(
                            {}
                            if dtype == DataType.SPARSE_FLOAT_VECTOR
                            else {"dim": 128 if dtype == DataType.BINARY_VECTOR else 16}
                        ),
                    },
                ),
            ],
        )
        target = batch.create(
            "target",
            [
                (
                    "required",
                    dtype,
                    {}
                    if dtype == DataType.SPARSE_FLOAT_VECTOR
                    else {"dim": 128 if dtype == DataType.BINARY_VECTOR else 16},
                ),
                (
                    "optional",
                    dtype,
                    {
                        "nullable": True,
                        **(
                            {}
                            if dtype == DataType.SPARSE_FLOAT_VECTOR
                            else {"dim": 128 if dtype == DataType.BINARY_VECTOR else 16}
                        ),
                    },
                ),
            ],
        )
        assert batch.client.describe_collection(source)["fields"] == batch.client.describe_collection(target)["fields"]
        rows = plain_rows(range(32))
        for row in rows:
            row["required"] = vector_value(dtype, row["id"])
            # Offset the optional field by one four-row group to preserve zero and boundary vectors.
            row["optional"] = None if row["id"] % 4 == 0 else vector_value(dtype, (row["id"] + 4) % len(rows))
        assert any(
            row["optional"] is not None and not np.array_equal(row["required"], row["optional"]) for row in rows
        ), dtype
        truth = {row["id"]: deepcopy(row) for row in rows}
        batch.client.insert(source, deepcopy(rows))
        batch.client.flush(source)
        for name in (source, target):
            indexes = batch.client.prepare_index_params()
            for field in ("required", "optional"):
                index, metric, params = (
                    ("BIN_FLAT", "HAMMING", {})
                    if dtype == DataType.BINARY_VECTOR
                    else (
                        ("SPARSE_INVERTED_INDEX", "IP", {})
                        if dtype == DataType.SPARSE_FLOAT_VECTOR
                        else (
                            ("HNSW", "L2", {"M": 8, "efConstruction": 64})
                            if dtype == DataType.INT8_VECTOR
                            else ("FLAT", "L2", {})
                        )
                    )
                )
                indexes.add_index(field, index_name=field + "_idx", index_type=index, metric_type=metric, params=params)
            batch.client.create_index(name, indexes)
        self._assert_vectors(batch, source, dtype, truth)
        uri = batch.snapshot(source)
        batch.import_ok(target, uri, 32, label="SI-FN-20/" + dtype.name)
        for reload in (False, True):
            if reload:
                batch.client.release_collection(target)
            self._assert_vectors(batch, target, dtype, truth)

    @staticmethod
    def _assert_vectors(batch, name, dtype, truth):
        batch.assert_rows(name, list(truth.values()), fields=["id", "marker", "vec"])
        search_params = {
            "metric_type": (
                "HAMMING"
                if dtype == DataType.BINARY_VECTOR
                else "IP"
                if dtype == DataType.SPARSE_FLOAT_VECTOR
                else "L2"
            ),
            "params": {"ef": 64} if dtype == DataType.INT8_VECTOR else {},
        }
        for field in ("required", "optional"):
            actual = batch.client.query(name, filter="", output_fields=["id", field], limit=33)
            assert len(actual) == 32 and {row["id"] for row in actual} == set(truth)
            for row in actual:
                assert set(row) == {"id", field}
                expected, value = decoded(dtype, truth[row["id"]][field]), decoded(dtype, row[field])
                if expected is None:
                    assert value is None
                elif dtype in (DataType.BINARY_VECTOR, DataType.SPARSE_FLOAT_VECTOR):
                    assert value == expected, (row["id"], field)
                else:
                    np.testing.assert_array_equal(value, expected)
            valid = {pk for pk, row in truth.items() if row[field] is not None}
            for pk in (1, 15, 31):
                results = batch.client.search(
                    name,
                    [truth[pk][field]],
                    anns_field=field,
                    limit=5,
                    search_params=search_params,
                    output_fields=["marker"],
                )
                assert len(results) == 1, (name, field, pk, len(results))
                hits = results[0]
                assert len(hits) == 5 and len({hit["id"] for hit in hits}) == 5
                assert {hit["id"] for hit in hits} <= valid
                oracle = {
                    candidate: distance(
                        dtype, decoded(dtype, truth[pk][field]), decoded(dtype, truth[candidate][field])
                    )
                    for candidate in valid
                }
                ordered = sorted(oracle.values(), reverse=dtype == DataType.SPARSE_FLOAT_VECTOR)
                cutoff = ordered[4]
                tolerance = 1e-5 * max(1, abs(cutoff))
                better = (
                    {candidate for candidate, score in oracle.items() if score > cutoff + tolerance}
                    if dtype == DataType.SPARSE_FLOAT_VECTOR
                    else {candidate for candidate, score in oracle.items() if score < cutoff - tolerance}
                )
                assert better <= {hit["id"] for hit in hits}
                assert all(
                    oracle[hit["id"]] >= cutoff - tolerance
                    if dtype == DataType.SPARSE_FLOAT_VECTOR
                    else oracle[hit["id"]] <= cutoff + tolerance
                    for hit in hits
                )
                scores = []
                for hit in hits:
                    entity = hit["entity"]
                    assert set(entity) == {"marker"}, (name, field, pk, set(entity))
                    assert entity["marker"] == truth[hit["id"]]["marker"]
                    expected = distance(
                        dtype, decoded(dtype, truth[pk][field]), decoded(dtype, truth[hit["id"]][field])
                    )
                    assert np.isclose(hit["distance"], expected, rtol=1e-5, atol=1e-5), (hit, expected)
                    scores.append(hit["distance"])
                assert scores == sorted(scores, reverse=dtype == DataType.SPARSE_FLOAT_VECTOR)
            if field == "optional":
                null_pks = sorted(set(truth) - valid)
                assert null_pks
                results = batch.client.search(
                    name,
                    [truth[1][field]],
                    anns_field=field,
                    filter=f"id in {null_pks}",
                    limit=5,
                    search_params=search_params,
                )
                assert len(results) == 1 and not results[0], (name, dtype, null_pks, results)
