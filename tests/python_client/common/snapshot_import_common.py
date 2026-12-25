"""Snapshot Import fixtures, inspectors and value checks."""

import hashlib
import io
import json
import math
import os
import posixpath
import random
import re
import struct
import sys
import time
from contextlib import contextmanager
from copy import deepcopy
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from urllib.parse import quote, unquote, urlsplit
from uuid import uuid4

import fastavro
import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
import requests
import urllib3
from base.client_v2_base import TestMilvusClientV2Base
from common import common_func as cf
from common.compaction_utils import (
    expected_pk_policy,
    is_milvus_30,
    management_get,
    strict_pk_snapshot,
    writes_segment_indexes_to_manifest,
)
from common.external_table_common import build_external_spec, get_minio_config, new_minio_client
from common.pk_lookup_oracle import assert_index_coverage
from fastavro import reader, schemaless_reader
from minio.commonconfig import CopySource
from minio.credentials import StaticProvider
from minio.error import MinioAdminException, S3Error
from minio.minioadmin import MinioAdmin
from pymilvus import DataType, Function, FunctionType, SegmentState
from pymilvus.grpc_gen import common_pb2
from shapely import wkt
from utils.util_log import test_log as log


def object_bytes(storage, bucket, key):
    """Read a complete object and release its HTTP connection even if the read fails."""
    response = storage.get_object(bucket, key)
    try:
        return response.read()
    finally:
        response.close()
        response.release_conn()


def _object_key_suffix(key, directory):
    """Return the part after a directory component, including when it is at the bucket root."""
    _, separator, suffix = ("/" + key).rpartition(f"/{directory}/")
    assert separator and suffix, (key, directory)
    return suffix


def _data_key(base, path):
    """Resolve a manifest data path beneath the segment base's _data directory."""
    if path.startswith(base + "/_data/"):
        return path
    # Ordinary writer manifests store a filename relative to base/_data, not
    # minio.rootPath. Do not guess another root or enumerate unreferenced files.
    assert path and "/" not in path and path not in (".", ".."), f"unexpected data filename: {path}"
    return base + "/_data/" + path


def _export_request(url, action, payload, db_name, api_key):
    """Use the public REST export endpoints not yet wrapped by MilvusClient."""
    headers = {"DB-Name": db_name}
    if api_key:
        headers["Authorization"] = f"Bearer {api_key}"
    response = requests.post(
        f"{url.rstrip('/')}/v2/vectordb/jobs/snapshot/export{action}",
        json={"dbName": db_name, **payload},
        headers=headers,
        timeout=30,
    )
    response.raise_for_status()
    return response.json()


def export_snapshot(url, collection, snapshot, prefix, db_name, api_key, external_spec=None):
    """Return the create response, job ID, and whether teardown must retain resources.

    Pass a destination prefix and an external spec for external storage.
    A returned job ID takes precedence; call wait_for_snapshot_export before cleanup.
    HTTP, transport and decoding errors propagate before the caller can clear protection.
    """
    payload = {"collectionName": collection, "snapshotName": snapshot, "targetS3Path": prefix}
    if external_spec is not None:
        payload["externalSpec"] = external_spec
    result = _export_request(url, "", payload, db_name, api_key)
    code, data = result["code"], result.get("data")
    assert type(code) is int and (data is None or isinstance(data, dict)), "Invalid Export create response"
    raw_job_id = (data or {}).get("jobId")
    job_id = str(raw_job_id) if re.fullmatch(r"[1-9][0-9]*", str(raw_job_id)) else None
    # REST binding, target-path validation, and source lookup can reject
    # Export before it creates a job.
    message = result.get("message", "")
    rejected = (
        raw_job_id is None
        and isinstance(message, str)
        and (
            (code == 1802 and "missing required parameters" in message)
            or (code in (1100, 1101) and "target_s3_path is required" in message)
            or (code == 100 and "collection not found" in message)
            or (code == 2600 and "snapshot not found" in message)
        )
    )
    if job_id:
        log.info(f"Snapshot export job_id={job_id}, prefix={prefix}")
    return result, job_id, not rejected


def wait_for_snapshot_export(url, job_id, db_name, api_key, timeout=300):
    """Poll the specified export job until it reaches a terminal state.

    Return the progress payload for either Completed or Failed. The caller
    checks the outcome, and pytest fails if the polling deadline expires.
    """
    deadline = time.monotonic() + timeout
    progress = None
    while time.monotonic() < deadline:
        response = _export_request(url, "/describe", {"jobId": str(job_id)}, db_name, api_key)
        assert response["code"] == 0, response
        progress = response["data"]
        assert str(progress["jobId"]) == str(job_id), progress
        if progress["state"] in ("ExportSnapshotCompleted", "ExportSnapshotFailed"):
            return progress
        time.sleep(1)
    pytest.fail(f"Snapshot export {job_id} did not finish within {timeout}s: {progress}")


def _private_export_prefix(prefix):
    """Only accept prefixes generated by the snapshot fixtures in this suite."""
    assert re.fullmatch(
        r"snapshot_import_(?:sm02|fn01|fn02|fn03|fn04|fn05|fn06|fn07|fn08|fn09|fn10|fn11|fn12|fn13|fn14|fn16|fn17)_[0-9a-f]{32}/export_[ab]/",
        prefix,
    ), prefix
    return prefix


def remove_snapshot_export(store, bucket, prefix):
    """Delete only objects under one validated, test-owned export prefix."""
    prefix = _private_export_prefix(prefix)
    for obj in list(store.list_objects(bucket, prefix=prefix, recursive=True)):
        assert obj.object_name.startswith(prefix)
        store.remove_object(bucket, obj.object_name)
    assert not list(store.list_objects(bucket, prefix=prefix, recursive=True)), prefix


def relocate_snapshot_bundle(store, bucket, metadata_uri, source_prefix, target_prefix, expected_rows):
    """Copy the published small smoke-test bundle byte-for-byte, then remove the old copy."""
    source_prefix = _private_export_prefix(source_prefix)
    target_prefix = _private_export_prefix(target_prefix)
    assert source_prefix != target_prefix
    assert not list(store.list_objects(bucket, prefix=target_prefix, recursive=True))
    uri = urlsplit(metadata_uri)
    assert uri.scheme in ("s3", "minio") and uri.netloc and not uri.query and not uri.fragment
    assert uri.username is None and uri.password is None
    uri_bucket, metadata_key = unquote(uri.path.lstrip("/")).split("/", 1)
    assert uri_bucket == bucket and metadata_key.startswith(source_prefix)

    snapshot_root, anchor, _ = metadata_key.rpartition("/snapshots/")
    assert anchor and (snapshot_root + "/").startswith(source_prefix)
    # Completed is published before the exporter removes its private staging copy.
    # This temporary object is not part of the bundle and can disappear during listing.
    staging_key = snapshot_root + "/_staging/metadata.json"
    objects = [
        obj
        for obj in store.list_objects(bucket, prefix=source_prefix, recursive=True)
        if obj.object_name != staging_key
    ]
    keys = {obj.object_name for obj in objects}
    assert metadata_key in keys and all(key.startswith(source_prefix) for key in keys)
    metadata = json.loads(_read_object(store, bucket, metadata_key))
    assert metadata.get("layout") in ("SnapshotLayoutSelfContained", 2)
    descriptors = metadata["manifest_list"]
    assert descriptors and len(descriptors) == len(set(descriptors)) and set(descriptors) <= keys
    segments = [
        _segment_header(_read_object(store, bucket, key), int(metadata["format_version"])) for key in descriptors
    ]
    assert {s["segment_id"] for s in segments} == {int(i) for i in metadata["segment_ids"]}
    data_segments = [s for s in segments if s["num_of_rows"] > 0]
    assert data_segments and all(s["storage_version"] == 3 for s in data_segments)
    assert sum(s["num_of_rows"] for s in data_segments) == expected_rows
    manifests = {int(m["segment_id"]): json.loads(m["manifest"]) for m in metadata["storagev2_manifest_list"]}
    for segment in data_segments:
        manifest = manifests[segment["segment_id"]]
        assert manifest["base_path"].startswith(snapshot_root + "/files/") and manifest["ver"] > 0
        assert any(key.startswith(manifest["base_path"].rstrip("/") + "/") for key in keys), manifest

    # Copy every published object, not only metadata/manifests. Do not rewrite file contents.
    copied = {}
    for obj in objects:
        source_key = obj.object_name
        target_key = target_prefix + source_key.removeprefix(source_prefix)
        digest = hashlib.sha256(_read_object(store, bucket, source_key)).hexdigest()
        store.copy_object(bucket, target_key, CopySource(bucket, source_key))
        assert store.stat_object(bucket, target_key).size == obj.size, target_key
        assert hashlib.sha256(_read_object(store, bucket, target_key)).hexdigest() == digest, target_key
        copied[target_key] = digest
        log.info(f"Snapshot bundle copy: {source_key} -> {target_key}, bytes={obj.size}, sha256={digest}")
    assert {
        obj.object_name for obj in store.list_objects(bucket, prefix=target_prefix, recursive=True)
    } == copied.keys()

    # Keep the source until the complete destination has been verified.
    remove_snapshot_export(store, bucket, source_prefix)
    for key, digest in copied.items():
        assert hashlib.sha256(_read_object(store, bucket, key)).hexdigest() == digest, key
    moved_key = target_prefix + metadata_key.removeprefix(source_prefix)
    return uri._replace(path=f"/{quote(bucket, safe='')}/{quote(moved_key, safe='/')}").geturl()


def _read_object(store, bucket, key):
    """Read a snapshot object as bytes and release the storage connection."""
    response = store.get_object(bucket, key)
    try:
        return response.read()
    finally:
        response.close()
        response.release_conn()


def _snapshot_read_path(path, metadata, metadata_key, bucket, layout):
    """Resolve fixture reads without rewriting metadata or captured object bytes."""
    assert path and "://" not in path and ".." not in path.split("/")
    if layout == "referenced":
        return path

    original_key = metadata["snapshot_info"]["s3_location"]
    if "://" in original_key:
        uri = urlsplit(original_key)
        assert uri.scheme in ("s3", "minio") and uri.netloc and not uri.query and not uri.fragment
        assert uri.username is None and uri.password is None
        original_bucket, original_key = unquote(uri.path.lstrip("/")).split("/", 1)
        assert original_bucket == bucket, "Inspector requires a same-bucket export"

    anchor = r"(?:(.*)/)?snapshots/[0-9]+/metadata/[0-9]+\.json"
    old_match = re.fullmatch(anchor, original_key)
    new_match = re.fullmatch(anchor, metadata_key)
    assert old_match and new_match, "SelfContained fixture requires a terminal metadata anchor"
    old_root, new_root = old_match[1] or "", new_match[1] or ""
    old_prefix = old_root + "/" if old_root else ""
    new_prefix = new_root + "/" if new_root else ""
    assert path.startswith(old_prefix), "Snapshot object is outside the original bundle root"
    return new_prefix + path.removeprefix(old_prefix)


def read_snapshot_objects(store, bucket, metadata_uri, layout="referenced", *, allow_empty=False):
    """Read the exact metadata and segment descriptors; do not follow live metadata."""
    uri = urlsplit(metadata_uri)
    assert uri.scheme in ("s3", "minio") and uri.netloc and not uri.query and not uri.fragment
    assert uri.username is None and uri.password is None
    uri_bucket, key = unquote(uri.path.lstrip("/")).split("/", 1)
    assert uri_bucket == bucket, (uri_bucket, bucket)
    objects = {key: _read_object(store, bucket, key)}
    metadata = json.loads(objects[key])
    layouts = {"referenced": ("SnapshotLayoutReferenced", 1), "self_contained": ("SnapshotLayoutSelfContained", 2)}
    assert metadata.get("layout") in layouts[layout], metadata.get("layout")
    paths = metadata.get("manifest_list", [])
    has_inline = layout == "referenced" and any(
        item.get("segment_meta") is not None for item in metadata.get("storagev2_manifest_list", [])
    )
    assert paths or has_inline or allow_empty, "Snapshot must contain segment descriptors"
    assert len(paths) == len(set(paths)), "Snapshot must contain unique segment descriptors"
    for path in paths:
        path = _snapshot_read_path(path, metadata, key, bucket, layout)
        objects[path] = _read_object(store, bucket, path)
    return objects


def _read_snapshot_segments(store, bucket, metadata_uri, layout, *, allow_empty=False, include_logs=True):
    """Combine Avro headers with inline V3 metadata for referenced snapshots."""
    objects = read_snapshot_objects(store, bucket, metadata_uri, layout, allow_empty=allow_empty)
    _, metadata_key = unquote(urlsplit(metadata_uri).path.lstrip("/")).split("/", 1)
    metadata = json.loads(objects[metadata_key])
    version = int(metadata.get("format_version", 0))
    assert version >= 0, f"Invalid snapshot format: {version}"
    segments = [
        _segment_header(
            objects[_snapshot_read_path(path, metadata, metadata_key, bucket, layout)],
            version,
            include_logs=include_logs,
        )
        for path in metadata.get("manifest_list", [])
    ]
    if layout == "referenced":
        channels = metadata.get("collection", {}).get("virtual_channel_names", [])
        for item in metadata.get("storagev2_manifest_list", []):
            meta = item.get("segment_meta")
            if meta is None:
                continue
            channel = meta.get("channel_name", "")
            if "channel_index" in meta:
                index = int(meta["channel_index"])
                assert 0 <= index < len(channels), "Invalid inline channel index"
                channel = channels[index]
            level = meta.get("segment_level", 0)
            if isinstance(level, str):
                level = {"Legacy": 0, "L0": 1, "L1": 2, "L2": 3}[level]
            assert level != 1, "L0 segments require Avro descriptors"
            segments.append(
                {
                    **meta,
                    "segment_id": int(item["segment_id"]),
                    "partition_id": int(meta.get("partition_id", 0)),
                    "segment_level": level,
                    # Inline protojson omits the default false value.
                    "is_sorted": meta.get("is_sorted", False),
                    "manifest_has_index": meta.get("manifest_has_index", False),
                    "channel_name": channel,
                    "num_of_rows": int(meta.get("num_of_rows", 0)),
                    "commit_timestamp": int(meta.get("commit_timestamp", 0)),
                    "storage_version": 3,
                }
            )
    assert len({s["segment_id"] for s in segments}) == len(segments)
    assert {s["segment_id"] for s in segments} == {int(i) for i in metadata.get("segment_ids", [])}
    return metadata, segments, objects, metadata_key


def read_referenced_snapshot(store, bucket, metadata_uri):
    """Return metadata, decoded segment headers and original object bytes."""
    metadata, segments, objects, _ = _read_snapshot_segments(
        store, bucket, metadata_uri, "referenced", include_logs=False
    )
    manifests = {int(m["segment_id"]): m["manifest"] for m in metadata.get("storagev2_manifest_list", [])}
    for segment in segments:
        if segment["num_of_rows"] > 0:
            manifest = json.loads(manifests[segment["segment_id"]])
            assert manifest["base_path"] and manifest["ver"] > 0, manifest
    return metadata, segments, objects


def read_snapshot_inventory(
    store, bucket, metadata_uri, layout="referenced", pk_type=DataType.INT64, *, allow_empty=False
):
    """Inspect the small fixture's captured V3 data and plaintext legacy L0.

    This is not a general snapshot reader: V3 L0 needs a separate manifest-aware
    inspector. Refuse that fixture instead of treating pathless summaries as empty.
    Returned object bytes include metadata, descriptors and inspected delete files.
    With allow_empty, a valid snapshot without data can be inspected as an incomplete fixture.
    """
    metadata, segments, objects, metadata_key = _read_snapshot_segments(
        store, bucket, metadata_uri, layout, allow_empty=allow_empty
    )
    data_segments = [s for s in segments if s["segment_level"] != 1 and s["num_of_rows"] > 0]
    assert data_segments or allow_empty, "Fixture requires at least one data segment"
    assert all(s["storage_version"] == 3 for s in data_segments)
    if data_segments:
        assert len({s["channel_name"] for s in data_segments}) == 1, "Fixture requires one source channel"
    manifests = snapshot_manifest_versions(metadata)
    assert all(s["segment_id"] in manifests for s in data_segments)
    deleted = set()
    for delta in (s for s in segments if s["segment_level"] == 1):
        assert delta["storage_version"] == 0, "Fixture inspection requires plaintext V1 L0, not a V3 L0 manifest"
        applicable = any(
            s["channel_name"] == delta["channel_name"] and delta["partition_id"] in (-1, s["partition_id"])
            for s in data_segments
        )
        for field in delta["deltalog_files"]:
            for entry in field["binlogs"]:
                path = _snapshot_read_path(entry["log_path"], metadata, metadata_key, bucket, layout)
                objects[path] = _read_object(store, bucket, path)
                records = _legacy_delete_records(objects[path], pk_type)
                timestamps = [ts for _, ts in records]
                timestamp_range = (min(timestamps), max(timestamps)) if timestamps else None
                log.info(
                    f"Snapshot L0 segment={delta['segment_id']}, channel={delta['channel_name']}, "
                    f"partition={delta['partition_id']}, applicable={applicable}, path={path}, "
                    f"pk_type={pk_type.name}, records={len(records)}, "
                    f"timestamp_range={timestamp_range}"
                )
                if applicable:
                    deleted.update(pk for pk, _ in records)
    return metadata, segments, objects, deleted


def read_snapshot_partition_inventory(
    store, bucket, metadata_uri, layout="referenced", case_id="SI-FN-05", *, allow_empty=False
):
    """Keep each captured legacy L0's source scope; optionally inspect an empty capture."""
    metadata, segments, objects, metadata_key = _read_snapshot_segments(
        store, bucket, metadata_uri, layout, allow_empty=allow_empty
    )
    data = [s for s in segments if s["segment_level"] != 1 and s["num_of_rows"] > 0]
    assert data or allow_empty, "Fixture requires at least one data segment"
    assert all(s["storage_version"] == 3 and s["channel_name"] for s in data)
    manifests = snapshot_manifest_versions(metadata)
    assert all(s["segment_id"] in manifests for s in data)
    deletes = {}
    for delta in (s for s in segments if s["segment_level"] == 1):
        assert delta["storage_version"] == 0, f"{case_id} inspector requires plaintext V1 L0"
        assert delta["channel_name"], "Captured L0 must identify its source channel"
        scope = (delta["channel_name"], delta["partition_id"])
        records = deletes.setdefault(scope, set())
        for field in delta["deltalog_files"]:
            for entry in field["binlogs"]:
                path = _snapshot_read_path(entry["log_path"], metadata, metadata_key, bucket, layout)
                objects[path] = _read_object(store, bucket, path)
                records.update(_legacy_delete_records(objects[path], DataType.INT64))
    log.info(
        f"{case_id} captured data scopes/rows={[(s['channel_name'], s['partition_id'], s['num_of_rows']) for s in data]}"
    )
    log.info(f"{case_id} captured L0 scope/PK/timestamp={deletes}")
    return metadata, data, deletes, objects


def read_snapshot_commit_timestamps(store, bucket, metadata_uri, layout="referenced"):
    """Require nonzero captured commit timestamps in the no-L0 FN-04 fixture."""
    _, segments, objects, deleted = read_snapshot_inventory(store, bucket, metadata_uri, layout)
    assert not deleted and all(s["segment_level"] != 1 for s in segments), "FN-04 main fixture must have no L0"
    timestamps = {
        s["segment_id"]: (s["num_of_rows"], s.get("commit_timestamp", 0)) for s in segments if s["num_of_rows"] > 0
    }
    assert timestamps and all(ts > 0 for _, ts in timestamps.values()), timestamps
    log.info(f"Captured {layout} rows/commit_ts={timestamps}")
    return timestamps, objects


def snapshot_manifest_versions(metadata):
    """Map source segment IDs to their exact packed manifest base/version."""
    manifests = {}
    for item in metadata.get("storagev2_manifest_list", []):
        manifest = json.loads(item["manifest"])
        assert manifest["base_path"] and manifest["ver"] > 0, manifest
        segment_id = int(item["segment_id"])
        assert segment_id not in manifests
        manifests[segment_id] = (manifest["base_path"], manifest["ver"])
    return manifests


def assert_snapshot_objects_unchanged(store, bucket, objects):
    """Compare each captured object with its original bytes using the same bucket and key."""
    for key, original in objects.items():
        assert _read_object(store, bucket, key) == original, f"Captured snapshot object changed: {key}"


def _legacy_delete_records(data, pk_type=DataType.INT64):
    """Decode V1 JSON or two-column Parquet without coercing PKs or timestamps."""
    assert pk_type in (DataType.INT64, DataType.VARCHAR), pk_type
    pk_class = int if pk_type == DataType.INT64 else str
    assert len(data) >= 4 and int.from_bytes(data[:4], "little") == 0xFFFABC, "Invalid V1 deltalog magic"
    offset, event_count, records = 4, 0, []
    while offset < len(data):
        assert len(data) - offset >= 17, "Truncated V1 event header"
        length = int.from_bytes(data[offset + 9 : offset + 13], "little")
        assert 17 <= length <= len(data) - offset, "Invalid V1 event length"
        event_type = data[offset + 8]
        if event_count == 0:
            assert event_type == 0 and length >= 81, "Invalid V1 descriptor"
        else:
            assert event_type == 2 and length > 33, "Invalid V1 delete event"
            table = pq.read_table(io.BytesIO(data[offset + 33 : offset + length]))
            assert table.num_columns in (1, 2)
            if table.num_columns == 1:
                entries = [json.loads(value) for value in table.column(0).to_pylist()]
                assert all(entry["pkType"] == int(pk_type) for entry in entries), "Unexpected delete PK type"
                pairs = [(entry["pk"], entry["ts"]) for entry in entries]
            else:
                pairs = list(zip(table.column(0).to_pylist(), table.column(1).to_pylist()))
            assert all(type(pk) is pk_class and type(ts) is int and 0 < ts < 2**64 for pk, ts in pairs)
            records.extend(pairs)
        offset += length
        event_count += 1
    assert event_count >= 2, "V1 deltalog has no delete payload"
    return records


def _segment_header(data, format_version, include_logs=False):
    """Read the V2-V5 binary prefix, or the V6+ self-describing Avro record.

    include_logs reads through deltalog_files using the version-specific prefix;
    later fields are not needed for these fixture checks.
    """
    if format_version >= 6:
        assert data.startswith(b"Obj\x01"), f"Snapshot V{format_version} requires an Avro container"
        records = list(reader(io.BytesIO(data)))
        assert len(records) == 1, "Expected one segment per descriptor"
        return records[0]
    assert format_version in (2, 3, 4, 5), f"Unsupported snapshot format: {format_version}"
    position = {
        "type": "record",
        "name": "AvroMsgPosition",
        "fields": [
            {"name": name, "type": dtype}
            for name, dtype in (
                ("channel_name", "string"),
                ("msg_id", "bytes"),
                ("msg_group", "string"),
                ("timestamp", "long"),
            )
        ],
    }
    schema = {
        "type": "record",
        "name": "ManifestHeader",
        "fields": [
            {"name": name, "type": dtype}
            for name, dtype in (
                ("segment_id", "long"),
                ("partition_id", "long"),
                ("segment_level", "long"),
                ("channel_name", "string"),
                ("num_of_rows", "long"),
                ("start_position", position),
                ("dml_position", "AvroMsgPosition"),
                ("storage_version", "long"),
                ("is_sorted", "boolean"),
            )
        ],
    }
    if include_logs:
        if format_version >= 3:
            schema["fields"].append({"name": "commit_timestamp", "type": "long"})
        if format_version >= 5:
            schema["fields"].append({"name": "manifest_has_index", "type": "boolean"})
        binlog = {
            "type": "record",
            "name": "AvroBinlog",
            "fields": [
                {"name": name, "type": "string" if name == "log_path" else "long"}
                for name in (
                    "entries_num",
                    "timestamp_from",
                    "timestamp_to",
                    "log_path",
                    "log_size",
                    "log_id",
                    "memory_size",
                )
            ],
        }
        field_log = {"type": "record", "name": "AvroFieldBinlog", "fields": [{"name": "field_id", "type": "long"}]}
        if format_version >= 4:
            field_log["fields"].extend(
                [
                    {"name": "child_fields", "type": {"type": "array", "items": "long"}},
                    {"name": "format", "type": "string"},
                ]
            )
        field_log["fields"].append({"name": "binlogs", "type": {"type": "array", "items": binlog}})
        schema["fields"].extend(
            [
                {"name": "binlog_files", "type": {"type": "array", "items": field_log}},
                {"name": "deltalog_files", "type": {"type": "array", "items": "AvroFieldBinlog"}},
            ]
        )
    return schemaless_reader(io.BytesIO(data), schema)


# Private resources and public Import operations for the final snapshot cases.


def plain_rows(pks, marker_offset=1000):
    """Generate deterministic rows for the given PKs with a marker and a 16-dimensional vector."""
    return [{"id": pk, "marker": marker_offset + pk, "vec": [(pk * 16 + j) / 4096 for j in range(16)]} for pk in pks]


def request_snapshot_import(url, payload, api_key):
    """Return the create response, job ID and whether submission is still uncertain.

    Pass the REST payload and the session's API key. A returned job ID always
    takes precedence. HTTP/transport/decoding failures propagate so the caller
    keeps its resources protected.
    """
    __tracebackhide__ = True
    headers = {"DB-Name": payload["dbName"]}
    if api_key:
        headers["Authorization"] = f"Bearer {api_key}"
    response = requests.post(
        f"{url.rstrip('/')}/v2/vectordb/jobs/import/create", json=payload, headers=headers, timeout=30
    )
    response.raise_for_status()
    result = response.json()
    code = result["code"]
    data = result.get("data")
    assert type(code) is int and (data is None or isinstance(data, dict)), "Invalid Import create response"
    job_id = (data or {}).get("jobId")
    # REST binding can reject missing fields before dispatch. DataCoord
    # validates the request and captures the snapshot before broadcasting the job.
    message = result.get("message", "")
    admission_rejected = (
        job_id is None
        and code != 0
        and isinstance(message, str)
        and bool(message.strip())
        and (
            code in (100, 200, 800, 1100, 1101, 1102, 2100)
            or (code == 1802 and message.startswith("missing required parameters"))
            or "failed to validate import request:" in message
            or "failed to capture snapshot import source:" in message
        )
    )
    return result, job_id, not job_id and not admission_rejected


class BatchContext:
    """One test owns every collection, snapshot and copied object it creates."""

    def __init__(self, client, store, bucket, node, db="default"):
        """Set up per-test resource names, job tracking and evidence for the supplied database and bucket."""
        self.client, self.store, self.bucket = client, store, bucket
        self.prefix = f"snapshot_batch_{uuid4().hex}/"
        self.name = "snapshot_batch_" + uuid4().hex[:16]
        self.collections, self.snapshots, self.jobs = [], [], set()
        self.secret_tokens, self.events = [], []
        self.uncertain = False
        self.node = node
        self.url = cf.param_info.param_uri or f"http://{cf.param_info.param_host}:{cf.param_info.param_port}"
        self.db = db

    def redact(self, value):
        """Replace registered secret tokens in strings, including nested keys and values."""
        if isinstance(value, dict):
            return {self.redact(key): self.redact(item) for key, item in value.items()}
        if isinstance(value, (list, tuple)):
            return [self.redact(item) for item in value]
        if isinstance(value, str):
            for token in self.secret_tokens:
                value = value.replace(token, "<redacted>")
        return value

    def record(self, kind, **data):
        """Add an event to this test's evidence after redacting registered tokens."""
        self.events.append(self.redact({"kind": kind, **data}))

    def create(self, suffix, extra=(), properties=None, partitions=()):
        """Create a private collection and return its name.

        Supply extra fields as (name, dtype, options) tuples. Collection
        properties and named partitions are optional.
        """
        name = self.name + "_" + suffix
        schema = self.client.create_schema(auto_id=False, enable_dynamic_field=False)
        schema.add_field("id", DataType.INT64, is_primary=True)
        schema.add_field("vec", DataType.FLOAT_VECTOR, dim=16)
        schema.add_field("marker", DataType.INT64)
        for field_name, dtype, options in extra:
            schema.add_field(field_name, dtype, **options)
        indexes = self.client.prepare_index_params()
        indexes.add_index("vec", index_name="vec_idx", index_type="FLAT", metric_type="L2")
        self.collections.append(name)
        self.client.create_collection(
            name,
            schema=schema,
            shards_num=1,
            consistency_level="Strong",
            properties=properties or {},
        )
        self.client.create_index(name, indexes)
        for partition in partitions:
            self.client.create_partition(name, partition)
        return name

    def snapshot(self, source, layout="referenced", protect=3600):
        """Capture a snapshot of the source collection and return its metadata URI.

        Pass layout="self_contained" to export it to the test's private prefix.
        The protect value is the compaction protection period in seconds.
        """
        name = self.name + "_snap_" + str(len(self.snapshots))
        self.snapshots.append((source, name))
        self.client.create_snapshot(name, source, db_name=self.db, compaction_protection_seconds=protect)
        uri = self.client.describe_snapshot(name, source, db_name=self.db).s3_location
        if layout == "self_contained":
            uri = self.export(source, name, uri)
        self.record("snapshot", source=source, layout=layout, uri=uri)
        return uri

    def export(self, source, name, uri):
        """Export the specified existing snapshot into this test's private object prefix."""
        location = urlsplit(uri)
        export = location._replace(path=f"/{self.bucket}/{self.prefix}export_{len(self.snapshots)}/").geturl()
        self.uncertain = True
        submit, job, self.uncertain = export_snapshot(
            self.url, source, name, export, self.db, cf.param_info.param_token
        )
        assert job, self.redact(submit)
        result = wait_for_snapshot_export(self.url, job, self.db, cf.param_info.param_token)
        self.uncertain = False
        assert submit["code"] == 0, self.redact(submit)
        assert result["state"] == "ExportSnapshotCompleted", self.redact(result)
        return result["snapshotMetadataURI"]

    def put(self, key, data):
        """Write raw bytes or JSON-encoded data to a key under this test's private prefix."""
        assert key.startswith(self.prefix), key
        if not isinstance(data, bytes):
            data = json.dumps(data).encode()
        self.store.put_object(self.bucket, key, io.BytesIO(data), len(data))

    def metadata(self, uri):
        """Decode the snapshot metadata JSON from a URI in this context's bucket."""
        bucket, key = unquote(urlsplit(uri).path.lstrip("/")).split("/", 1)
        assert bucket == self.bucket
        return json.loads(object_bytes(self.store, bucket, key))

    def metadata_copy(self, uri, label, mutate):
        """Apply mutate to a metadata copy, save it under a private prefix, and return its URI."""
        original = self.metadata(uri)
        changed = deepcopy(original)
        mutate(changed)
        old_key = unquote(urlsplit(uri).path.lstrip("/")).split("/", 1)[1]
        suffix = _object_key_suffix(old_key, "snapshots")
        key = self.prefix + label + "/snapshots/" + suffix
        self.put(key, changed)
        return urlsplit(uri)._replace(path=f"/{self.bucket}/{key}").geturl()

    def request(self, target, uri, options=None, files=None, partition=None, label="import"):
        """Submit an Import and return the decoded create response.

        With no overrides, use the snapshot URI as the only input and
        auto-commit. Pass files for a custom file list, options to replace
        the default options, or partition to select a target partition.
        Track any returned job ID so teardown can preserve resources while
        it may still be active. Wait for the job separately.
        """
        opts = {"backup": "true", "source_type": "snapshot", "auto_commit": "true", "timeout": "90s"}
        if options is not None:
            opts = options
        payload = {
            "collectionName": target,
            "dbName": self.db,
            "files": [[uri]] if files is None else files,
            "options": opts,
        }
        if partition is not None:
            payload["partitionName"] = partition
        self.uncertain = True
        result, job, self.uncertain = request_snapshot_import(self.url, payload, cf.param_info.param_token)
        if job:
            self.jobs.add(str(job))
        assert not self.uncertain, self.redact(result)
        log.info(f"SNAPSHOT_BATCH node={self.node}, label={label}, job_id={job}, code={result.get('code')}")
        self.record("request", label=label, target=target, response=result)
        return result

    def wait(self, job, timeout=180):
        """Return terminal progress for the specified Import job.

        Check the job ID in each response. A Completed or Failed job is
        removed from cleanup tracking. Pytest fails if the deadline expires.
        """
        headers = {"DB-Name": self.db}
        if cf.param_info.param_token:
            headers["Authorization"] = "Bearer " + cf.param_info.param_token
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            response = requests.post(
                self.url + "/v2/vectordb/jobs/import/describe",
                json={"dbName": self.db, "jobId": str(job)},
                headers=headers,
                timeout=30,
            )
            response.raise_for_status()
            result = response.json()
            assert result["code"] == 0, self.redact(result)
            data = result["data"]
            assert str(data.get("jobId")) == str(job), (job, self.redact(data))
            if data["state"] in ("Completed", "Failed"):
                self.jobs.discard(str(job))
                self.record("terminal", job_id=str(job), progress=data)
                return data
            time.sleep(1)
        pytest.fail(f"Import {job} did not become terminal within {timeout}s")

    def import_ok(self, target, uri, rows, options=None, label="positive"):
        """Submit a snapshot Import, require completion with the expected row count, and return progress."""
        result = self.request(target, uri, options=options, label=label)
        assert result["code"] == 0, self.redact(result)
        progress = self.wait(result["data"]["jobId"])
        assert progress["state"] == "Completed" and progress["importedRows"] == rows, self.redact(progress)
        return progress

    def import_rejected(self, target, uri, *, options=None, files=None, partition=None, label, reason=(), failure=None):
        """Submit a snapshot import and assert that it fails with a nonempty error.

        Use failure=("create", pattern) to require a nonzero response code,
        no jobId, and a match against the create response's message.
        Use failure=("job", pattern) to require an accepted job that reaches
        Failed and a match against that job's reason. Both use a
        case-insensitive regular expression search.

        Use reason=["keyword", ...] to accept either stage and require at least
        one case-insensitive substring match. If both checks are supplied,
        both must pass.

        Pass the target collection and snapshot URI, or override the input with
        files. The required label identifies this request in the test evidence.
        """
        result = self.request(target, uri, options=options, files=files, partition=partition, label=label)
        stage = "create" if result["code"] != 0 else "job"
        if stage == "job":
            progress = self.wait(result["data"]["jobId"])
            assert progress["state"] == "Failed", self.redact(progress)
            message = progress.get("reason", "")
        else:
            message = result.get("message", "")
        assert message, self.redact(result)
        if reason:
            assert any(token.lower() in message.lower() for token in reason), self.redact(message)
        if failure:
            expected_stage, pattern = failure
            assert stage == expected_stage, (label, expected_stage, stage, self.redact(message))
            if expected_stage == "create":
                assert not (result.get("data") or {}).get("jobId"), (label, self.redact(result))
            assert re.search(pattern, message, re.IGNORECASE), (label, pattern, self.redact(message))
        self.record("rejected", label=label, stage=stage, reason=message)

    def assert_rows(self, name, rows, fields=None):
        """Load a collection and check exact PKs, projected values and total row count."""
        expected = {row["id"]: row for row in rows}
        assert len(expected) == len(rows)
        fields = list(rows[0]) if fields is None and rows else fields or ["id", "marker", "vec"]
        self.client.load_collection(name)
        deadline = time.monotonic() + 120
        while True:
            actual = self.client.query(
                name, filter="", output_fields=fields, limit=len(rows) + 1, consistency_level="Strong", timeout=30
            )
            if len(actual) >= len(rows) or time.monotonic() >= deadline:
                break
            time.sleep(1)
        assert len(actual) == len(rows), (name, len(actual), len(rows))
        assert len({row["id"] for row in actual}) == len(actual)
        assert {row["id"] for row in actual} == set(expected)
        for row in actual:
            assert set(row) == set(fields)
            for field in fields:
                if field == "vec":
                    np.testing.assert_array_equal(row[field], np.asarray(expected[row["id"]][field], dtype=np.float32))
                else:
                    assert row[field] == expected[row["id"]][field], (
                        row["id"],
                        field,
                        row[field],
                        expected[row["id"]][field],
                    )
        assert self.client.query(name, filter="", output_fields=["count(*)"])[0]["count(*)"] == len(rows)

    def reload_assert(self, name, rows, fields=None):
        """Validate the rows both before and after releasing and reloading the collection."""
        self.assert_rows(name, rows, fields)
        self.client.release_collection(name)
        self.client.load_collection(name)
        self.assert_rows(name, rows, fields)

    def close(self):
        """Run teardown and save any configured evidence even if cleanup raises."""
        try:
            self._cleanup()
        finally:
            self._save_evidence()

    def _save_evidence(self):
        """Write the recorded events to a per-test JSON file when SNAPSHOT_BATCH_EVIDENCE is set."""
        output = os.getenv("SNAPSHOT_BATCH_EVIDENCE")
        if output:
            path = Path(output)
            path.mkdir(parents=True, exist_ok=True)
            (path / (self.node.replace("/", "_").replace(":", "_") + ".json")).write_text(
                json.dumps(self.events, indent=2)
            )

    def _cleanup(self):
        """Remove owned snapshots, collections and objects once no Import or uncertain work is tracked."""
        if self.jobs or self.uncertain:
            log.warning(f"Unknown active work; preserving private resources for {self.node}")
            return
        for source, snapshot in reversed(self.snapshots):
            if self.client.has_collection(source):
                if snapshot in self.client.list_snapshots(source, db_name=self.db):
                    self.client.drop_snapshot(snapshot, source, db_name=self.db)
        for name in reversed(self.collections):
            if self.client.has_collection(name):
                self.client.drop_collection(name)
        for obj in list(self.store.list_objects(self.bucket, prefix=self.prefix, recursive=True)):
            assert obj.object_name.startswith(self.prefix)
            self.store.remove_object(self.bucket, obj.object_name)


class SnapshotBatchBase(TestMilvusClientV2Base):
    """Independent collections; no global RBAC or unrelated collection cleanup."""

    skip_global_role_cleanup = True

    def setup_method(self, method):
        """Run base pytest setup and initialize the per-test collection and resource group lists."""
        super().setup_method(method)
        self.tear_down_collection_names, self.resource_group_list = [], []

    @pytest.fixture
    def batch(self, db_name, minio_host, minio_bucket, request):
        """Yield a per-test BatchContext and close its context and client during teardown."""
        client = self._client(db_name=db_name)
        cfg = get_minio_config(minio_host, minio_bucket)
        context = BatchContext(client, new_minio_client(cfg), cfg["bucket"], request.node.name, db_name)
        try:
            yield context
        finally:
            try:
                context.close()
            finally:
                client.close()


def avro_manifest(store, bucket, base, version):
    """Read the single Avro manifest record for the given segment base and version."""
    key = base.rstrip("/") + f"/_metadata/manifest-{version}.avro"
    records = list(fastavro.reader(io.BytesIO(object_bytes(store, bucket, key))))
    assert len(records) == 1
    return records[0]


# FN-16 private MinIO source identities and read-only storage checks.


class _RedactedSpec(str):
    """Serialize normally on the wire, but redact nested pytest argument representations."""

    def __repr__(self):
        """Show a placeholder in diagnostics instead of the external spec."""
        return "<redacted external_spec>"


@dataclass(repr=False)
class ExternalSnapshotBucket:
    """Hold the private source bucket, its clients and the read and write external specs."""

    store: object
    reader: object
    bucket: str
    prefix: str
    read_spec: str
    write_spec: str


@contextmanager
def external_snapshot_bucket(cfg, tmp_path, retain):
    """Own a new bucket/user/policy; preserve all dependencies if a job may be active."""
    store = new_minio_client(cfg)
    identity = uuid4().hex
    bucket = f"snapshot-import-fn16-{identity}"
    prefix = f"snapshot_import_fn16_{identity}/export_a/"
    user, secret, policy = f"fn16{identity[:16]}", uuid4().hex, f"fn16-ro-{identity}"
    admin = MinioAdmin(
        cfg["address"],
        StaticProvider(cfg["access_key"], cfg["secret_key"]),
        secure=cfg["secure"],
        http_client=urllib3.PoolManager(timeout=urllib3.Timeout(connect=10, read=30), retries=False),
    )
    policy_file = tmp_path / "source-readonly-policy.json"
    policy_file.write_text(
        json.dumps(
            {
                "Version": "2012-10-17",
                "Statement": [
                    {
                        "Effect": "Allow",
                        "Action": ["s3:GetBucketLocation", "s3:ListBucket"],
                        "Resource": [f"arn:aws:s3:::{bucket}"],
                    },
                    {
                        "Effect": "Allow",
                        "Action": ["s3:GetObject"],
                        "Resource": [f"arn:aws:s3:::{bucket}/*"],
                    },
                ],
            }
        )
    )
    bucket_attempted = user_attempted = policy_attempted = False
    try:
        bucket_attempted = True
        store.make_bucket(bucket)
        policy_attempted = True
        admin.policy_add(policy, str(policy_file))
        user_attempted = True
        admin.user_add(user, secret)
        admin.policy_set(policy, user=user)
        read_cfg = {**cfg, "bucket": bucket, "access_key": user, "secret_key": secret}
        yield ExternalSnapshotBucket(
            store,
            new_minio_client(read_cfg),
            bucket,
            prefix,
            _RedactedSpec(build_external_spec(read_cfg)),
            _RedactedSpec(build_external_spec(cfg)),
        )
    finally:
        if retain():
            log.warning(f"Export/Import may be active; retaining FN-16 source bucket={bucket} and its reader")
        else:
            _cleanup_source_resources(
                store, bucket, prefix, admin, user, policy, bucket_attempted, user_attempted, policy_attempted
            )


def _cleanup_source_resources(
    store, bucket, prefix, admin, user, policy, bucket_attempted, user_attempted, policy_attempted
):
    """Reconcile unique owned names even after a lost create response; try every cleanup."""
    original = sys.exc_info()[1]
    errors = []

    def bucket_cleanup():
        """Delete the private export prefix and remove the bucket only once it is empty."""
        remove_snapshot_export(store, bucket, prefix)
        # Retain unexpected objects; still revoke the no-longer-needed reader below.
        assert not list(store.list_objects(bucket, recursive=True)), bucket
        store.remove_bucket(bucket)

    actions = [
        (bucket_attempted, bucket_cleanup),
        (user_attempted, lambda: admin.user_remove(user)),
        (policy_attempted, lambda: admin.policy_remove(policy)),
    ]
    for attempted, cleanup in actions:
        if not attempted:
            continue
        try:
            cleanup()
        except S3Error as error:
            if error.code != "NoSuchBucket":
                errors.append(error)
        except MinioAdminException as error:
            try:
                code = json.loads(error._body).get("Code")
            except (ValueError, TypeError, AttributeError):
                code = None
            if code not in ("XMinioAdminNoSuchUser", "XMinioAdminNoSuchPolicy"):
                errors.append(error)
        except Exception as error:
            errors.append(error)
    if errors:
        if original is None:
            raise ExceptionGroup("FN-16 private resource cleanup failed", errors)
        for error in errors:
            original.add_note(f"FN-16 cleanup also failed: {type(error).__name__}")


def foreign_export_uri(instance_uri, bucket, prefix):
    """Keep the server-reported endpoint, never use the local port-forward address."""
    uri = urlsplit(instance_uri)
    assert uri.scheme in ("s3", "minio") and uri.netloc and not uri.query and not uri.fragment
    assert uri.username is None and uri.password is None
    return uri._replace(path=f"/{bucket}/{prefix}").geturl()


def bundle_fingerprints(store, bucket, prefix, timeout=60):
    """Wait only for the exporter's transient staging object, then hash the published bundle."""
    deadline = time.monotonic() + timeout
    while True:
        objects = list(store.list_objects(bucket, recursive=True))
        assert objects and all(obj.object_name.startswith(prefix) for obj in objects), bucket
        if not any("/_staging/" in obj.object_name for obj in objects):
            break
        assert time.monotonic() < deadline, "Snapshot exporter staging cleanup did not finish"
        time.sleep(1)
    return {
        obj.object_name: (obj.size, hashlib.sha256(object_bytes(store, bucket, obj.object_name)).hexdigest())
        for obj in objects
    }


def assert_source_readonly(source, target_bucket, fingerprints):
    """Check every source GET and verify that this identity cannot write or read the target bucket."""
    assert bundle_fingerprints(source.reader, source.bucket, source.prefix) == fingerprints
    key = source.prefix + "readonly-probe"
    try:
        with pytest.raises(S3Error) as error:
            source.reader.put_object(source.bucket, key, io.BytesIO(b"probe"), 5)
        assert error.value.code == "AccessDenied", error.value.code
    finally:
        # Clean up even if the policy unexpectedly permits the write.
        source.store.remove_object(source.bucket, key)
    with pytest.raises(S3Error) as error:
        source.reader.stat_object(target_bucket, next(iter(fingerprints)))
    assert error.value.code == "AccessDenied", error.value.code


def assert_external_credentials_rejected(rejected):
    """Assert that a create response rejected the source storage identity before admitting a job."""
    __tracebackhide__ = True
    assert rejected["code"] != 0, "Invalid source credentials unexpectedly admitted an Import"
    assert not (rejected.get("data") or {}).get("jobId"), "Invalid credentials created an Import job"
    _, _, cause = rejected.get("message", "").lower().partition("failed to capture snapshot import source:")
    auth_error = re.search(
        r"\b(?:access[ _]?denied|invalidaccesskeyid|signaturedoesnotmatch|"
        r"request signature we calculated does not match)\b",
        cause,
    )
    assert auth_error, "Expected a source storage authentication or signature error"
    log.info(f"SI-FN-16 invalid source credential control: rejected before job admission ({auth_error.group()})")


def put_target_bucket_decoys(store, bucket, prefix, fingerprints):
    """Invalid same-key objects make any target-bucket fallback fail instead of silently passing."""
    for key in fingerprints:
        assert key.startswith(prefix)
        with pytest.raises(S3Error) as error:
            store.stat_object(bucket, key)
        assert error.value.code == "NoSuchKey", error.value.code
        payload = b"FN16_WRONG_BUCKET_OBJECT"
        store.put_object(bucket, key, io.BytesIO(payload), len(payload))


def assert_target_snapshot_storage(store, bucket, metadata_uri, collection_id, expected_rows):
    """Read exact target manifests and stat their data objects in the instance bucket."""
    metadata, segments, _ = read_referenced_snapshot(store, bucket, metadata_uri)
    _, key = unquote(urlsplit(metadata_uri).path.lstrip("/")).split("/", 1)
    anchor = re.fullmatch(r"(?:(.*)/)?snapshots/[0-9]+/metadata/[0-9]+\.json", key)
    assert anchor
    root = f"{anchor[1]}/" if anchor[1] else ""
    data = [segment for segment in segments if segment["num_of_rows"] > 0]
    assert data and sum(segment["num_of_rows"] for segment in data) == expected_rows
    locations = snapshot_manifest_versions(metadata)
    inspected = []
    for segment in data:
        assert segment["storage_version"] == 3, segment
        base, version = locations[segment["segment_id"]]
        assert base == f"{root}insert_log/{collection_id}/{segment['partition_id']}/{segment['segment_id']}"
        manifest_key = f"{base}/_metadata/manifest-{version}.avro"
        records = list(fastavro.reader(io.BytesIO(object_bytes(store, bucket, manifest_key))))
        assert len(records) == 1 and records[0]["column_groups"]
        for group in records[0]["column_groups"]:
            assert group["files"]
            for entry in group["files"]:
                path = entry["path"]
                if not path.startswith(base + "/_data/"):
                    assert path and "/" not in path and path not in (".", ".."), path
                    path = f"{base}/_data/{path}"
                assert store.stat_object(bucket, path).size > 0, path
                inspected.append(path)
    assert inspected
    log.info(f"SI-FN-16 target storage bucket={bucket}, collection_id={collection_id}, data_objects={inspected}")


def assert_external_snapshot_search(results, queries, expected):
    """Check exact FLAT/L2 top-5, allowing only equal-distance boundary ties."""
    assert len(results) == len(queries)
    for vector, hits in zip(queries, results):
        distances = {
            pk: float(np.sum((np.array(row["vec"], dtype=np.float64) - vector) ** 2)) for pk, row in expected.items()
        }
        threshold = sorted(distances.values())[4]
        strict = {pk for pk, distance in distances.items() if distance < threshold}
        allowed = {pk for pk, distance in distances.items() if distance <= threshold}
        ids = {hit["id"] for hit in hits}
        assert len(hits) == len(ids) == 5 and strict <= ids <= allowed
        for hit in hits:
            assert hit["entity"] == {"source_uid": expected[hit["id"]]["source_uid"]}
            assert hit["distance"] == pytest.approx(distances[hit["id"]], rel=1e-5, abs=1e-6)
        assert [hit["distance"] for hit in hits] == sorted(hit["distance"] for hit in hits)


# Stored function-output codecs for SI-FN-14.

FUNCTION_CASES = [
    ("minhash", DataType.VARCHAR),
    ("embedding_float", DataType.VARCHAR),
    ("embedding_float", DataType.TEXT),
]
FUNCTION_CASE_IDS = [f"{family}_{dtype.name.lower()}" for family, dtype in FUNCTION_CASES]


def function_spec(family, tei_endpoint):
    """Output type, field options, function, and compatible index/search parameters."""
    if family == "minhash":
        dtype, field, kind = DataType.BINARY_VECTOR, {"dim": 512}, FunctionType.MINHASH
        params = {"num_hashes": 16, "shingle_size": 3}
        index_type, metric, index_params = "MINHASH_LSH", "MHJACCARD", {"mh_lsh_band": 8}
    else:
        assert family == "embedding_float", family
        dtype, field, kind = DataType.FLOAT_VECTOR, {"dim": 768}, FunctionType.TEXTEMBEDDING
        params = {"provider": "TEI", "endpoint": tei_endpoint}
        index_type, metric, index_params = "FLAT", "L2", {}
    function = Function(
        name="text_to_output",
        function_type=kind,
        input_field_names=["doc"],
        output_field_names=["output"],
        params=params,
    )
    return dtype, field, function, index_type, metric, index_params


def function_rows(ids=range(32)):
    """Per-PK markers/text/vectors expose output permutation without a model oracle."""
    return [
        {
            "id": i,
            "doc": f"snapshot import document row{i} topic{i % 4} token{i} 中文 共同 共同",
            "marker": 1000 + i,
            "vec": [(i * 32 + j) / 4096 for j in range(32)],
        }
        for i in ids
    ]


def normalize_output(family, value):
    """Normalize storage/API representations without regenerating any output."""
    assert value is not None
    if family == "minhash":
        if isinstance(value, list) and len(value) == 1 and isinstance(value[0], bytes):
            value = value[0]
        assert isinstance(value, bytes) and len(value) == 64, "MinHash output must contain 512 bits"
        return value
    assert family == "embedding_float"
    values = np.asarray(value, dtype=np.float32)
    assert values.shape == (768,) and np.all(np.isfinite(values))
    return tuple(float(v) for v in values)


# Controlled legacy descriptor fixtures, explicitly distinct from historical backups.


def legacy_schema(version):
    """Build a fresh legacy schema from the frozen V2 wire layout."""
    # AvroSchemaV2 from internal/snapshotio/snapshot.go at b4f4bd5873.
    # Keep the wire field order fixed and independent of a source checkout.
    schema = {
        "type": "record",
        "name": "ManifestEntry",
        "fields": [
            {"name": "segment_id", "type": "long"},
            {"name": "partition_id", "type": "long"},
            {"name": "segment_level", "type": "long"},
            {"name": "channel_name", "type": "string"},
            {"name": "num_of_rows", "type": "long"},
            {
                "name": "start_position",
                "type": {
                    "type": "record",
                    "name": "AvroMsgPosition",
                    "fields": [
                        {"name": "channel_name", "type": "string"},
                        {"name": "msg_id", "type": "bytes"},
                        {"name": "msg_group", "type": "string"},
                        {"name": "timestamp", "type": "long"},
                    ],
                },
            },
            {"name": "dml_position", "type": "AvroMsgPosition"},
            {"name": "storage_version", "type": "long"},
            {"name": "is_sorted", "type": "boolean"},
            {
                "name": "binlog_files",
                "type": {
                    "type": "array",
                    "items": {
                        "type": "record",
                        "name": "AvroFieldBinlog",
                        "fields": [
                            {"name": "field_id", "type": "long"},
                            {
                                "name": "binlogs",
                                "type": {
                                    "type": "array",
                                    "items": {
                                        "type": "record",
                                        "name": "AvroBinlog",
                                        "fields": [
                                            {"name": "entries_num", "type": "long"},
                                            {"name": "timestamp_from", "type": "long"},
                                            {"name": "timestamp_to", "type": "long"},
                                            {"name": "log_path", "type": "string"},
                                            {"name": "log_size", "type": "long"},
                                            {"name": "log_id", "type": "long"},
                                            {"name": "memory_size", "type": "long"},
                                        ],
                                    },
                                },
                            },
                        ],
                    },
                },
            },
            {"name": "deltalog_files", "type": {"type": "array", "items": "AvroFieldBinlog"}},
            {"name": "statslog_files", "type": {"type": "array", "items": "AvroFieldBinlog"}},
            {"name": "bm25_statslog_files", "type": {"type": "array", "items": "AvroFieldBinlog"}},
            {
                "name": "index_files",
                "type": {
                    "type": "array",
                    "items": {
                        "type": "record",
                        "name": "AvroIndexFilePathInfo",
                        "fields": [
                            {"name": "segment_id", "type": "long"},
                            {"name": "field_id", "type": "long"},
                            {"name": "index_id", "type": "long"},
                            {"name": "build_id", "type": "long"},
                            {"name": "index_name", "type": "string"},
                            {
                                "name": "index_params",
                                "type": {
                                    "type": "array",
                                    "items": {
                                        "type": "record",
                                        "name": "AvroKeyValuePair",
                                        "fields": [
                                            {"name": "key", "type": "string"},
                                            {"name": "value", "type": "string"},
                                        ],
                                    },
                                },
                            },
                            {"name": "index_file_paths", "type": {"type": "array", "items": "string"}},
                            {"name": "serialized_size", "type": "long"},
                            {"name": "index_version", "type": "long"},
                            {"name": "num_rows", "type": "long"},
                            {"name": "current_index_version", "type": "int"},
                            {"name": "mem_size", "type": "long"},
                            {"name": "current_scalar_index_version", "type": "int", "default": 0},
                            {"name": "index_store_path_version", "type": "int", "default": 0},
                        ],
                    },
                },
            },
            {
                "name": "text_index_files",
                "type": {
                    "type": "array",
                    "items": {
                        "type": "record",
                        "name": "AvroTextIndexEntry",
                        "fields": [
                            {"name": "field_id", "type": "long"},
                            {
                                "name": "stats",
                                "type": {
                                    "type": "record",
                                    "name": "AvroTextIndexStats",
                                    "fields": [
                                        {"name": "field_id", "type": "long"},
                                        {"name": "version", "type": "long"},
                                        {"name": "files", "type": {"type": "array", "items": "string"}},
                                        {"name": "log_size", "type": "long"},
                                        {"name": "memory_size", "type": "long"},
                                        {"name": "build_id", "type": "long"},
                                    ],
                                },
                            },
                        ],
                    },
                },
            },
            {
                "name": "json_key_index_files",
                "type": {
                    "type": "array",
                    "items": {
                        "type": "record",
                        "name": "AvroJSONKeyIndexEntry",
                        "fields": [
                            {"name": "field_id", "type": "long"},
                            {
                                "name": "stats",
                                "type": {
                                    "type": "record",
                                    "name": "AvroJSONKeyStats",
                                    "fields": [
                                        {"name": "field_id", "type": "long"},
                                        {"name": "version", "type": "long"},
                                        {"name": "files", "type": {"type": "array", "items": "string"}},
                                        {"name": "log_size", "type": "long"},
                                        {"name": "memory_size", "type": "long"},
                                        {"name": "build_id", "type": "long"},
                                        {"name": "json_key_stats_data_format", "type": "long"},
                                    ],
                                },
                            },
                        ],
                    },
                },
            },
        ],
    }
    fields = schema["fields"]
    if version >= 3:
        index = next(i for i, field in enumerate(fields) if field["name"] == "is_sorted") + 1
        fields.insert(index, {"name": "commit_timestamp", "type": "long", "default": 0})
    if version >= 4:

        def visit(node):
            """Add the V4 fields to each nested AvroFieldBinlog record."""
            if isinstance(node, dict):
                if node.get("name") == "AvroFieldBinlog":
                    node["fields"][1:1] = [
                        {"name": "child_fields", "type": {"type": "array", "items": "long"}, "default": []},
                        {"name": "format", "type": "string", "default": ""},
                    ]
                for value in node.values():
                    visit(value)
            elif isinstance(node, list):
                for value in node:
                    visit(value)

        visit(schema)
    if version >= 5:
        index = next(i for i, field in enumerate(fields) if field["name"] == "commit_timestamp") + 1
        fields.insert(index, {"name": "manifest_has_index", "type": "boolean", "default": False})
    return schema


def copy_legacy_descriptors(batch, uri, layout):
    """Write genuine V2 wire descriptors (no commit field) pointing to captured data."""
    metadata = batch.metadata(uri)
    original = deepcopy(metadata)
    key = uri.split("/" + batch.bucket + "/", 1)[1]
    collection_id = _object_key_suffix(key, "snapshots").split("/", 1)[0]
    legacy_root = batch.prefix + "legacy"
    for item in metadata.get("storagev2_manifest_list", []):
        manifest = json.loads(item["manifest"])
        old_base = _snapshot_read_path(manifest["base_path"], original, key, batch.bucket, layout)
        new_base = legacy_root + "/files/insert_log/" + _object_key_suffix(old_base, "insert_log")
        objects = list(batch.store.list_objects(batch.bucket, prefix=old_base.rstrip("/") + "/", recursive=True))
        assert objects, "Captured V3 data dependencies missing"
        for obj in objects:
            destination = new_base + obj.object_name[len(old_base) :]
            assert destination.startswith(batch.prefix)
            batch.store.copy_object(batch.bucket, destination, CopySource(batch.bucket, obj.object_name))
            assert batch.store.stat_object(batch.bucket, destination).size == obj.size
        manifest["base_path"] = new_base
        item["manifest"] = json.dumps(manifest)
    commits = []
    format_version = int(original["format_version"])
    for index, path in enumerate(original["manifest_list"]):
        resolved = _snapshot_read_path(path, original, key, batch.bucket, layout)
        data = object_bytes(batch.store, batch.bucket, resolved)
        if format_version >= 6:
            record = _segment_header(data, format_version)
        else:
            record = fastavro.schemaless_reader(io.BytesIO(data), legacy_schema(format_version))
        for field in record.get("deltalog_files", []):
            for entry in field["binlogs"]:
                old_path = _snapshot_read_path(entry["log_path"], original, key, batch.bucket, layout)
                new_path = legacy_root + "/files/delta_log/" + _object_key_suffix(old_path, "delta_log")
                batch.store.copy_object(batch.bucket, new_path, CopySource(batch.bucket, old_path))
                assert object_bytes(batch.store, batch.bucket, new_path) == object_bytes(
                    batch.store, batch.bucket, old_path
                )
                entry["log_path"] = new_path
        commits.append(record.get("commit_timestamp", 0))
        output = io.BytesIO()
        fastavro.schemaless_writer(output, legacy_schema(2), record)
        descriptor = legacy_root + f"/snapshots/{collection_id}/segments/{record['segment_id']}.avro"
        batch.put(descriptor, output.getvalue())
        metadata["manifest_list"][index] = descriptor
        decoded = fastavro.schemaless_reader(io.BytesIO(output.getvalue()), legacy_schema(2))
        assert "commit_timestamp" not in decoded
    # The captured data keeps its actual V3 format. Only the snapshot descriptor is old.
    metadata["format_version"] = 2
    new_uri = batch.metadata_copy(uri, "legacy", lambda value: (value.clear(), value.update(metadata)))
    batch.record(
        "legacy_fixture",
        producer="current captured data + frozen Python AvroSchemaV2",
        real_historical_backup=False,
        original_commit_timestamps=commits,
        legacy_commit_timestamps=[0] * len(commits),
        layout=layout,
    )
    return new_uri, commits


def parquet_bytes(columns, packed_groups=None):
    """Use Arrow physical field IDs and fixed-width vectors, as the Go writer does."""
    fields, arrays = [], []
    for field_id, name, values, dtype in columns:
        fields.append(pa.field(name, dtype, nullable=False, metadata={b"PARQUET:field_id": str(field_id).encode()}))
        arrays.append(pa.array(values, type=dtype))
    output = io.BytesIO()
    table = pa.Table.from_arrays(arrays, schema=pa.schema(fields))
    if packed_groups is not None:
        # milvus-storage/common/metadata.cpp: one actual Arrow row group, full file-to-field mapping.
        group_fields = ";".join(",".join(str(column[0]) for column in group) for group in packed_groups)
        table = table.replace_schema_metadata(
            {
                b"row_group_metadata": f"{table.nbytes}|{table.num_rows}|0".encode(),
                b"storage_version": b"1.0.0",
                b"group_field_id_list": group_fields.encode(),
            }
        )
    pq.write_table(table, output, compression="zstd", row_group_size=table.num_rows)
    return output.getvalue()


def v1_insert_binlog(collection, partition, segment, field_id, dtype, timestamp, payload, original_size):
    """Encode the documented V1 descriptor + insert event around a real Parquet payload."""
    extra = json.dumps({"original_size": str(original_size), "nullable": False}).encode()
    # internal/storage/event_data.go: 8 event codes, fixed post-header sizes 52/16/... .
    descriptor = struct.pack("<qqqqQQi", collection, partition, segment, field_id, timestamp, timestamp, dtype)
    descriptor += bytes([52, 16, 16, 16, 16, 16, 16, 16]) + struct.pack("<i", len(extra)) + extra
    size = 17 + len(descriptor)
    header = struct.pack("<QBii", timestamp, 0, size, 4 + size)
    event_size = 17 + 16 + len(payload)
    event = struct.pack("<QBiiQQ", timestamp, 1, event_size, 4 + size + event_size, timestamp, timestamp)
    return b"\xbc\xfa\xff\x00" + header + descriptor + event + payload


def build_legacy_storage_fixture(batch, version):
    """Construct actual V1/V2 files; require a positive backup Import before negative snapshot testing."""
    assert version in (1, 2)
    storage_version = 0 if version == 1 else 2  # internal/storage/rw.go: StorageV1=0, StorageV2=2
    source = batch.create("producer", properties={"collection.autocompaction.enabled": "false"})
    rows = plain_rows(range(32))
    connection, context = batch.client._get_connection(), batch.client._generate_call_context()
    timestamp = connection.insert_rows(source, rows, context=context, timeout=30).timestamp
    batch.client.flush(source)
    uri = batch.snapshot(source)
    metadata = batch.metadata(uri)
    key = urlsplit(uri).path.split("/" + batch.bucket + "/", 1)[1]
    assert len(metadata["manifest_list"]) == 1
    descriptor_key = _snapshot_read_path(metadata["manifest_list"][0], metadata, key, batch.bucket, "referenced")
    encoded = object_bytes(batch.store, batch.bucket, descriptor_key)
    reader = fastavro.reader(io.BytesIO(encoded))
    schema, record = reader.writer_schema, next(reader)
    collection = batch.client.describe_collection(source)["collection_id"]
    partition, segment = record["partition_id"], record["segment_id"]
    root = batch.prefix + f"storage_v{version}"
    prefix = root + f"/files/insert_log/{collection}/{partition}/{segment}"
    info = batch.client.describe_collection(source)
    fields = {field["name"]: field["field_id"] for field in info["fields"]}
    columns = [
        (0, "RowID", list(range(1, 33)), pa.int64()),
        (1, "Timestamp", [timestamp] * 32, pa.int64()),
        (fields["id"], "id", [row["id"] for row in rows], pa.int64()),
        (fields["vec"], "vec", [np.asarray(row["vec"], dtype="<f4").tobytes() for row in rows], pa.binary(64)),
        (fields["marker"], "marker", [row["marker"] for row in rows], pa.int64()),
    ]
    groups = (
        [[column] for column in columns]
        if version == 1
        else [[column for column in columns if column[1] != "vec"], [columns[3]]]
    )
    logs, checksums = [], {}
    for group in groups:
        group_id = group[0][0]
        data = parquet_bytes(group, packed_groups=groups if version == 2 else None)
        if version == 1:
            dtype = 101 if group[0][1] == "vec" else 5
            data = v1_insert_binlog(
                collection, partition, segment, group_id, dtype, timestamp, data, 32 * (64 if dtype == 101 else 8)
            )
        path = prefix + f"/{group_id}/1"
        batch.put(path, data)
        checksums[path] = hashlib.sha256(data).hexdigest()
        logs.append(
            {
                "field_id": group_id,
                "child_fields": [],
                "format": "",
                "binlogs": [
                    {
                        "entries_num": 32,
                        "timestamp_from": timestamp,
                        "timestamp_to": timestamp,
                        "log_path": path,
                        "log_size": len(data),
                        "memory_size": 32 * 64,
                        "log_id": 1,
                    }
                ],
            }
        )
    control = batch.create("backup_control")
    response = batch.request(
        control,
        prefix,
        partition="_default",
        options={"backup": "true", "storage_version": str(storage_version), "auto_commit": "true"},
        label=f"SI-ER-03/V{version}_readability_control",
    )
    assert response["code"] == 0, response
    progress = batch.wait(response["data"]["jobId"])
    assert progress["state"] == "Completed" and progress["importedRows"] == len(rows), progress
    batch.reload_assert(control, rows)
    record.update(
        storage_version=storage_version, binlog_files=logs, statslog_files=[], deltalog_files=[], commit_timestamp=0
    )
    out = io.BytesIO()
    fastavro.writer(out, schema, [record])
    new_descriptor = root + f"/snapshots/{collection}/segments/{segment}.avro"
    batch.put(new_descriptor, out.getvalue())
    metadata["manifest_list"] = [new_descriptor]
    metadata["storagev2_manifest_list"] = []
    result = batch.metadata_copy(uri, f"storage_v{version}", lambda value: (value.clear(), value.update(metadata)))
    batch.record(
        "constructed_storage_fixture",
        storage_version=storage_version,
        storage_format=f"V{version}",
        generator="Python V1 envelope/Arrow packed Parquet",
        physical_file_checksums=checksums,
        positive_backup_control=True,
        historical_release_artifact=False,
    )
    return {"uri": result, "physical_file_checksums": checksums, "layout": "referenced"}


def reexport_owned_legacy_snapshot(batch, source, uri, restore_dir):
    """Convert only this test's snapshot artifact to V2, export via API, then restore every byte.

    Live row files, collection metadata and etcd are never changed. This exercises
    the named-snapshot exporter reading an actual old wire snapshot, not a fresh
    snapshot reconstructed from today's catalog (which would restore the commit).
    """
    from common.snapshot_import_common import export_snapshot, wait_for_snapshot_export

    assert source in batch.collections
    assert batch.snapshots[-1][0] == source
    snapshot_name = batch.snapshots[-1][1]
    assert batch.client.describe_snapshot(snapshot_name, source, db_name=batch.db).s3_location == uri
    metadata = batch.metadata(uri)
    collection = batch.client.describe_collection(source)["collection_id"]
    key = urlsplit(uri).path.split("/" + batch.bucket + "/", 1)[1]
    root, anchor, suffix = key.rpartition("/snapshots/")
    assert root and anchor and suffix.startswith(f"{collection}/metadata/")
    owner_prefix = f"{root}/snapshots/{collection}/"
    originals = {key: object_bytes(batch.store, batch.bucket, key)}
    replacements = {}
    for path in metadata["manifest_list"]:
        resolved = _snapshot_read_path(path, metadata, key, batch.bucket, "referenced")
        assert resolved.startswith(owner_prefix), "Cannot mutate an unrelated snapshot artifact"
        data = object_bytes(batch.store, batch.bucket, resolved)
        originals[resolved] = data
        record = next(fastavro.reader(io.BytesIO(data)))
        out = io.BytesIO()
        fastavro.schemaless_writer(out, legacy_schema(2), record)
        replacements[resolved] = out.getvalue()
    metadata["format_version"] = 2
    replacements[key] = json.dumps(metadata).encode()
    export_uri = urlsplit(uri)._replace(path=f"/{batch.bucket}/{batch.prefix}reexport/").geturl()
    restore_dir.mkdir(parents=True, exist_ok=False)
    recovery = {}
    for index, (path, data) in enumerate(originals.items()):
        backup = restore_dir / f"{index}.bin"
        backup.write_bytes(data)
        recovery[path] = {"backup": str(backup), "sha256": hashlib.sha256(data).hexdigest()}
    (restore_dir / "manifest.json").write_text(json.dumps(recovery, indent=2))
    try:
        for path, data in replacements.items():
            batch.store.put_object(batch.bucket, path, io.BytesIO(data), len(data))
            assert object_bytes(batch.store, batch.bucket, path) == data
        batch.uncertain = True
        submit, job, batch.uncertain = export_snapshot(
            batch.url, source, snapshot_name, export_uri, batch.db, cf.param_info.param_token
        )
        assert job, batch.redact(submit)
        progress = wait_for_snapshot_export(batch.url, job, batch.db, cf.param_info.param_token)
        batch.uncertain = False
        assert submit["code"] == 0, batch.redact(submit)
        assert progress["state"] == "ExportSnapshotCompleted", progress
        exported = progress["snapshotMetadataURI"]
    finally:
        if batch.uncertain:
            # A timeout/transport error does not stop the exporter. Freeze its inputs,
            # preserve owned resources and the original bytes until terminal state is proven.
            batch.record(
                "owned_snapshot_restore_pending", source=source, recovery_manifest=str(restore_dir / "manifest.json")
            )
        else:
            for path, data in reversed(list(originals.items())):
                batch.store.put_object(batch.bucket, path, io.BytesIO(data), len(data))
                assert object_bytes(batch.store, batch.bucket, path) == data
            batch.record(
                "owned_snapshot_restored",
                source=source,
                sha256={path: info["sha256"] for path, info in recovery.items()},
            )
    batch.record("legacy_reexport", job_id=job, uri=exported, input_format=2)
    return exported


# FN-17 V3 ownership evidence from captured manifests; no live metadata guessing.


class IndexEvidencePending(Exception):
    """An eligible snapshot has not yet captured a real index artifact."""


def ownership_runtime_config():
    """Read the required exported settings; never print or persist the full config response."""
    strict = expected_pk_policy() == "pk_indexed"
    config = management_get("/api/v1/_cluster/configs", {}, timeout=30)

    def value(key):
        """Look up a config key in canonical or lowercased form and return its value as text."""
        canonical = re.sub(r"[._/]", "", key.lower())
        raw = config[canonical] if canonical in config else config[key.lower()]
        return str(raw).split("[", 1)[0]

    assert value("common.storage.useLoonFFI").lower() == "true", "FN-17 V3 target configuration is required"
    threshold = int(value("dataNode.text.inlineThreshold"))
    minimum = int(value("indexCoord.segment.minSegmentNumRowsToEnableIndex"))
    assert threshold > 0 and 0 <= minimum <= 4096, "FN-17 4096-row fixture cannot prove real indexing at this threshold"
    result = {"text_inline_threshold": threshold, "index_min_segment_rows": minimum, "target_storage_version": 3}
    result["require_pk_manifest"] = strict and writes_segment_indexes_to_manifest(10)
    log.info(f"SI-FN-17 runtime settings={result}")
    return result


def ownership_rows(threshold):
    """4096 unique rows; eight scattered LOB values per TEXT column."""
    vectors = np.random.default_rng(17).random((4096, 32)).astype(np.float32)
    unit = "中文🙂/owned snapshot/"
    long_text = unit * (max(96 * 1024, threshold + 1024) // len(unit.encode("utf-8")) + 1)
    # One LOB per column in each 512-row block, on different PKs.
    lob_pks = {"text_a": set(range(3, 4096, 512)), "text_b": set(range(2, 4096, 512))}

    def text(name, pk, kind):
        """Generate an empty, inline or LOB TEXT value for this field and PK."""
        if kind == 0:
            return ""
        prefix = f"{name}:PK={pk}:"
        if pk in lob_pks[name]:
            return prefix + long_text
        return prefix + ("中文🙂" if kind == 2 else "short English")

    return [
        {
            "id": pk,
            "marker": 1000 + pk,
            "vec": vectors[pk].tolist(),
            "text_a": text("text_a", pk, pk % 4),
            "text_b": text("text_b", pk, (pk + 1) % 4),
        }
        for pk in range(4096)
    ]


def snapshot_file_fingerprints(store, bucket, keys):
    """Hash only explicit captured files; stream large LOBs with bounded client memory."""
    result = {}
    for key in sorted(set(keys)):
        size = store.stat_object(bucket, key).size
        response = store.get_object(bucket, key)
        digest, received = hashlib.sha256(), 0
        try:
            for chunk in iter(lambda: response.read(1024 * 1024), b""):
                digest.update(chunk)
                received += len(chunk)
        finally:
            response.close()
            response.release_conn()
        assert received == size, key
        result[key] = (size, digest.hexdigest())
    assert result
    return result


def owned_bundle_fingerprints(store, bucket, prefix, timeout=60):
    """The primary bucket is shared: enumerate ONLY this validated private export prefix."""
    _private_export_prefix(prefix)
    deadline = time.monotonic() + timeout
    while True:
        objects = list(store.list_objects(bucket, prefix=prefix, recursive=True))
        assert objects and all(item.object_name.startswith(prefix) for item in objects), prefix
        if not any("/_staging/" in item.object_name for item in objects):
            return snapshot_file_fingerprints(store, bucket, [item.object_name for item in objects])
        assert time.monotonic() < deadline, "FN-17 private export staging cleanup exceeded 60s"
        time.sleep(min(1, max(0, deadline - time.monotonic())))


def assert_owned_index_definition(definitions, index_name, index_type, index_params, mmap):
    """Check the collection mmap property and exact vector index definition."""
    assert str(definitions["collection"]["properties"]["mmap.enabled"]).lower() == str(mmap).lower()
    assert set(definitions["indexes"]) == {index_name}
    index = definitions["indexes"][index_name]
    assert index["field_name"] == "vec" and index["index_type"] == index_type and index["metric_type"] == "L2"
    assert {key: int(index[key]) for key in index_params} == index_params


def _index_objects(base, entry, segment, index_root, collection_id, direct_paths=None):
    """Match ManifestIndexRelativePath and IndexPathBuilder, including legitimate '..' walks."""
    if direct_paths is None:
        path = entry["path"]
        assert path and "://" not in path and not path.startswith("/")
        directory = posixpath.normpath(posixpath.join(base, "_index", path))
        names = entry["index_file_keys"]
        files = [directory + "/" + name for name in names]
    else:
        files = direct_paths
        assert files
        directory = posixpath.dirname(files[0])
        assert all(posixpath.dirname(path) == directory for path in files)
        names = [posixpath.basename(path) for path in files]
    build, version = int(entry["build_id"]), int(entry["index_version"])
    assert build > 0 and version >= 0
    path_version = int(entry["index_store_path_version"])
    if path_version == 2:
        if direct_paths is None:
            # Segment-rooted paths are literal object keys. Do not clean aliases.
            assert entry["path"] == f"{build}/{version}", entry
        expected = posixpath.join(base, "_index", str(build), str(version))
    elif path_version == 1:
        suffix = f"index_v1/{collection_id}/{segment['partition_id']}/{segment['segment_id']}/{build}/{version}"
        expected = posixpath.join(index_root, suffix)
    else:
        assert path_version == 0, f"Unsupported index path version: {path_version}"
        suffix = f"index_files/{build}/{version}/{segment['partition_id']}/{segment['segment_id']}"
        expected = posixpath.join(index_root, suffix)
    assert directory == expected, f"Index path version {path_version}: expected {expected}, got {directory}"
    assert names and len(names) == len(set(names))
    assert all(name and "/" not in name and name not in (".", "..") for name in names)
    return files


def _owned_pk_files(store, bucket, base, manifest, segment, pk, index_root, collection_id, required):
    """Only a packed manifest entry can prove publication of a system build."""
    # FN-17 creates only a user vector index. A positive ID on the PK
    # field is unexpected even when system publication is optional.
    entries = [item for item in manifest.get("indexes", []) if int(item["index_id"]) < 0 or int(item["field_id"]) == pk]
    if not entries:
        if required and segment["num_of_rows"] > 0:
            raise IndexEvidencePending(f"FN-17 missing system PK index for segment {segment['segment_id']}")
        return []
    assert len(entries) == 1, "duplicate system PK index"
    entry = entries[0]
    assert (int(entry["index_id"]), int(entry["field_id"]), entry["index_type"]) == (-pk, pk, "STL_SORT"), entry
    assert int(entry["num_rows"]) == segment["num_of_rows"]
    assert entry.get("index_name") == "__milvus_pk_lookup" and entry.get("mem_size", -1) >= 0, entry
    if required or "manifest_has_index" in segment:
        assert segment.get("manifest_has_index") is True, (
            f"FN-17 missing manifest_has_index for {segment['segment_id']}"
        )
    if required:
        # Only fresh V3 targets captured with manifest publication enabled require this layout.
        assert int(entry["index_version"]) > 0, f"FN-17 invalid system PK dispatch version: {entry}"
        assert int(entry["index_store_path_version"]) == 2, f"expected segment-rooted PK index: {entry}"
    keys = _index_objects(base, entry, segment, index_root, collection_id)
    sizes = [store.stat_object(bucket, key).size for key in keys]
    assert all(size > 0 for size in sizes) and sum(sizes) == int(entry["serialized_size"]), entry
    return keys


def _snapshot_vector_definition(metadata, segments, vector_field_id, index_name):
    # FN-17 creates exactly one public vector index. System PK artifacts
    # belong in the packed manifest, never in restore DDL or explicit files.
    definitions = metadata.get("indexes", [])
    assert len(definitions) == 1, f"FN-17 unexpected snapshot index definitions: {definitions}"
    definition = definitions[0]
    index_id = int(definition["indexID"])
    assert index_id > 0 and definition["index_name"] == index_name and int(definition["fieldID"]) == vector_field_id, (
        f"FN-17 unexpected snapshot index definition: {definition}"
    )
    for segment in segments:
        for item in segment.get("index_files", []):
            assert (int(item["field_id"]), int(item["index_id"])) == (vector_field_id, index_id), (
                f"FN-17 unexpected snapshot index file on segment {segment['segment_id']}: {item['index_id']}"
            )
    return definition


def inspect_snapshot_ownership(
    store,
    bucket,
    uri,
    collection_id,
    vector_field_id,
    index_name,
    index_type,
    index_params,
    *,
    minimum_rows,
    layout="referenced",
    pk_field_id=None,
    require_pk_manifest=False,
):
    """Check V3 data/LOB ownership and nonempty index files for every eligible segment."""
    metadata, segments, deletes, captured = read_snapshot_partition_inventory(
        store, bucket, uri, layout=layout, case_id="SI-FN-17"
    )
    assert not deletes and sum(segment["num_of_rows"] for segment in segments) == 4096
    definition = _snapshot_vector_definition(metadata, segments, vector_field_id, index_name)
    params = {item["key"]: item["value"] for item in definition["index_params"]}
    assert params["index_type"].upper() == index_type and params["metric_type"].upper() == "L2"
    assert {key: int(params[key]) for key in index_params} == index_params
    uri_bucket, metadata_key = unquote(urlsplit(uri).path.lstrip("/")).split("/", 1)
    assert uri_bucket == bucket
    anchor = re.fullmatch(r"(?:(.*)/)?snapshots/[0-9]+/metadata/[0-9]+\.json", metadata_key)
    assert anchor
    root = anchor[1] or ""
    index_root = root if layout == "referenced" else posixpath.join(root, "files")
    versions = snapshot_manifest_versions(metadata)
    found = {
        "index_id": int(definition["indexID"]),
        "segment_ids": [],
        "segment_rows": {s["segment_id"]: s["num_of_rows"] for s in segments if s["num_of_rows"] > 0},
        "segment_layout": {
            s["segment_id"]: (
                s["partition_id"],
                s["storage_version"],
                s["is_sorted"],
                common_pb2.SegmentLevel.Name(s["segment_level"]),
            )
            for s in segments
            if s["num_of_rows"] > 0
        },
        "metadata_files": set(captured),
        "data_files": set(),
        "lob_files": set(),
        "index_files": set(),
        "pk_index_files": set(),
        "pk_builds": {},
    }
    eligible_segments = {segment["segment_id"] for segment in segments if segment["num_of_rows"] >= minimum_rows}
    segments_with_index = set()
    for segment in segments:
        found["segment_ids"].append(segment["segment_id"])
        base, version = versions[segment["segment_id"]]
        base = _snapshot_read_path(base, metadata, metadata_key, bucket, layout)
        if layout == "referenced":
            assert base == posixpath.join(
                root, f"insert_log/{collection_id}/{segment['partition_id']}/{segment['segment_id']}"
            )
        else:
            assert base.startswith(root + "/files/"), base
        manifest_key = f"{base}/_metadata/manifest-{version}.avro"
        found["metadata_files"].add(manifest_key)
        records = list(fastavro.reader(io.BytesIO(object_bytes(store, bucket, manifest_key))))
        assert len(records) == 1
        manifest = records[0]
        assert not manifest.get("delta_logs") and manifest["column_groups"]
        for group in manifest["column_groups"]:
            assert group["files"]
            for item in group["files"]:
                path = item["path"]
                if not path.startswith(base + "/_data/"):
                    assert path and "/" not in path and path not in (".", ".."), path
                    path = base + "/_data/" + path
                found["data_files"].add(path)
        lob_root = base.rsplit("/", 1)[0] + "/lobs/"
        for item in manifest.get("lob_files", []):
            path = item["path"]
            assert path and "://" not in path and ".." not in path.split("/")
            path = path if path.startswith(lob_root) else lob_root + path
            assert path.startswith(lob_root), path
            found["lob_files"].add(path)
        if pk_field_id is not None or require_pk_manifest:
            assert pk_field_id is not None
            files = _owned_pk_files(
                store, bucket, base, manifest, segment, pk_field_id, index_root, collection_id, require_pk_manifest
            )
            assert found["pk_index_files"].isdisjoint(files)
            found["pk_index_files"].update(files)
            if files:
                entry = next(item for item in manifest["indexes"] if int(item["index_id"]) < 0)
                found["pk_builds"][segment["segment_id"]] = (
                    int(entry["build_id"]),
                    int(entry["index_version"]),
                    tuple(sorted(files)),
                )
        # 9e0485da stores completed index files in the captured OCF segment record.
        # Newer runtimes can additionally publish them in the packed manifest.
        entries = [(entry, None) for entry in manifest.get("indexes", [])]
        for legacy in segment.get("index_files", []):
            assert int(legacy["segment_id"]) == segment["segment_id"]
            params = {item["key"]: item["value"] for item in legacy["index_params"]}
            entry = {**legacy, "index_type": params["index_type"]}
            files = [
                _snapshot_read_path(path, metadata, metadata_key, bucket, layout) for path in legacy["index_file_paths"]
            ]
            entries.append((entry, files))
        for entry, direct_paths in entries:
            if int(entry["field_id"]) != vector_field_id:
                continue
            assert entry["index_name"] == index_name, entry
            assert int(entry["index_id"]) == found["index_id"]
            assert int(entry["num_rows"]) == segment["num_of_rows"]
            paths = entry["index_file_keys"] if direct_paths is None else direct_paths
            if not paths and int(entry["serialized_size"]) == 0:
                continue  # An empty finished record does not prove an index was built.
            assert int(entry["serialized_size"]) > 0
            keys = _index_objects(base, entry, segment, index_root, collection_id, direct_paths)
            found["index_files"].update(keys)
            if segment["segment_id"] in eligible_segments:
                assert entry["index_type"].upper() == index_type, entry
                segments_with_index.add(segment["segment_id"])
    if not eligible_segments:
        raise IndexEvidencePending(f"FN-17 snapshot has no segment with at least {minimum_rows} rows")
    missing_indexes = eligible_segments - segments_with_index
    if missing_indexes:
        raise IndexEvidencePending(f"FN-17 missing {index_type} index artifacts for segments {sorted(missing_indexes)}")
    assert found["data_files"] and found["lob_files"] and found["index_files"]
    for kind in ("metadata_files", "data_files", "lob_files", "index_files"):
        for key in found[kind]:
            assert store.stat_object(bucket, key).size > 0, key
        found[kind] = sorted(found[kind])
    assert found["pk_index_files"].isdisjoint(found["index_files"])
    found["pk_index_files"] = sorted(found["pk_index_files"])
    found["eligible_segments"] = sorted(eligible_segments)
    log.info(f"SI-FN-17 {layout} storage evidence={found}")
    return found


def assert_owned_reload(previous, current):
    """An optional PK build may finish during reload. Already observed builds must survive."""
    for key in ("segment_rows", "segment_layout", "index_id", "index_files"):
        assert current[key] == previous[key], (key, current[key], previous[key])
    for sid, build in previous["pk_builds"].items():
        assert current["pk_builds"].get(sid) == build, (sid, current["pk_builds"].get(sid), build)


def _snapshot_segment_rows(segments, expected, layout, view, *, legacy_queryview=False):
    """A nonempty sealed segment has immutable physical rows across handoff."""
    rows = {}
    for segment in segments:
        sid = segment.segment_id
        if sid not in expected and segment.num_rows == 0:
            continue
        assert sid not in rows, f"FN-17 duplicate {view} segment {sid}"
        if sid in expected:
            assert segment.num_rows == expected[sid], (
                f"FN-17 {view} row mismatch for segment {sid}: snapshot={expected[sid]}, observed={segment.num_rows}"
            )
            version = segment.storage_version
            if view == "QueryView" and legacy_queryview and version == 0:
                version = layout[sid][1]
            observed = (segment.partition_id, version, segment.is_sorted, segment.level_name)
            assert observed == layout[sid], f"FN-17 {view} layout mismatch for {sid}: {observed} != {layout[sid]}"
            if view == "QueryView":
                assert segment.state_name == "Sealed" and segment.node_ids, f"FN-17 unplaced or unsealed: {segment}"
            else:
                assert segment.state_name == "Flushed", segment
        rows[sid] = segment.num_rows
    return rows


def wait_for_owned_indexes(client, name, evidence, index_name, index_type, num_rows, *, reloaded=False):
    """Correlate a captured target manifest with the serving segments."""
    assert evidence["index_id"] > 0
    eligible = set(evidence["eligible_segments"])
    expected = evidence["segment_rows"]
    layout = evidence["segment_layout"]
    assert layout.keys() == expected.keys() and all(version == 3 for _, version, _, _ in layout.values()), layout
    assert eligible and eligible <= expected.keys()
    assert sum(expected.values()) == num_rows, expected
    # Import can finish with a sorted L1 before its system index is scheduled.
    # Strict mode allows one DataCoord reconciliation (10 x 60s by default).
    policy = expected_pk_policy()
    strict = policy == "pk_indexed"
    unsorted = {sid for sid, (_, _, ordered, _) in layout.items() if not ordered}
    started = time.monotonic()
    deadline = started + (660 if strict and not reloaded else 90)
    legacy_queryview = None
    if unsorted and policy == "either":
        legacy_queryview = is_milvus_30(
            client._get_connection(), deadline=deadline, context=client._generate_call_context()
        )
    if policy == "sorted" or legacy_queryview:
        assert not unsorted, f"FN-17 unsorted snapshot segments: {sorted(unsorted)}"
    required = set(expected) if strict else unsorted
    if policy == "none":
        required = set()
    if required:
        collection_id = client.describe_collection(name)["collection_id"]
    persisted, serving, readiness = {}, {}, {}
    while (remaining := deadline - time.monotonic()) > 0:
        segments = client.list_segments(name, states=[SegmentState.Flushed], timeout=min(30, remaining))
        persisted = _snapshot_segment_rows(segments, expected, layout, "DataCoord")
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            continue
        observed = client.list_loaded_segments(name, timeout=min(30, remaining))
        # A later healthy handoff must not hide a leaked system index.
        for segment in observed:
            assert segment.index_id >= 0, f"FN-17 exposed internal index: {segment}"
            if segment.segment_id in expected and segment.index_id:
                assert segment.index_id == evidence["index_id"], segment
                assert segment.index_name in (index_name, index_type), segment
        if legacy_queryview is None and any(s.segment_id in expected and s.storage_version == 0 for s in observed):
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                continue
            legacy_queryview = is_milvus_30(
                client._get_connection(), deadline=deadline, context=client._generate_call_context()
            )
        serving = _snapshot_segment_rows(observed, expected, layout, "QueryView", legacy_queryview=legacy_queryview)
        if required:
            readiness = strict_pk_snapshot(collection_id, required, deadline, expected_policy=policy)
            if reloaded:
                # QueryView may still be converging. The already published DC
                # index must remain ready throughout that handoff.
                assert all(readiness.get(sid) is True for sid in required), (
                    f"FN-17 system PK index lost on reload: required={required}, observed={readiness}"
                )
        if time.monotonic() >= deadline:
            continue
        if persisted == serving == expected and all(readiness.get(sid) is True for sid in required):
            log.info(f"FN-17 {name} serving {expected} after {time.monotonic() - started:.1f}s")
            break
        time.sleep(min(2, max(0, deadline - time.monotonic())))
    else:
        raise AssertionError(
            f"FN-17 expected {expected} in {name}, DataCoord={persisted}, QueryView={serving}, pk_ready={readiness}"
        )
    # GetQuerySegmentInfo exposes only public indexes (#57284). Check the
    # system lookup independently via the DC gate and captured manifest.
    for segment in observed:
        if segment.segment_id in eligible:
            assert segment.index_id == evidence["index_id"], segment
    vector = client.describe_index(name, index_name)
    assert_index_coverage(vector, "vec", index_type, num_rows)


def assert_owned_index_search(results, queries, rows, required_hits):
    """Check indexed hits against an exact L2 oracle with a per-query recall floor."""
    expected = {row["id"]: row for row in rows}
    ids = list(expected)
    vectors = np.asarray([expected[pk]["vec"] for pk in ids], dtype=np.float64)
    assert len(results) == len(queries)
    for vector, hits in zip(queries, results):
        hit_ids = {hit["id"] for hit in hits}
        assert len(hits) == len(hit_ids) == 5
        exact_distances = np.sum((vectors - vector) ** 2, axis=1)
        top = np.argsort(exact_distances, kind="stable")[:6]
        assert exact_distances[top[4]] < exact_distances[top[5]], "ambiguous exact top-5 boundary"
        nearest = {ids[i] for i in top[:5]}
        assert len(hit_ids & nearest) >= required_hits, (hit_ids, nearest)
        for hit in hits:
            assert hit["id"] in expected
            row = expected[hit["id"]]
            assert hit["entity"] == {"marker": row["marker"]}
            distance = float(np.sum((np.asarray(row["vec"], dtype=np.float64) - vector) ** 2))
            np.testing.assert_allclose(hit["distance"], distance, rtol=1e-5, atol=1e-6)
        distances = [hit["distance"] for hit in hits]
        assert distances == sorted(distances)


# Small input truth and strict value checks for SI-FN-19 (no server access).

SCALAR_TYPES = (
    DataType.BOOL,
    DataType.INT8,
    DataType.INT16,
    DataType.INT32,
    DataType.INT64,
    DataType.FLOAT,
    DataType.DOUBLE,
    DataType.VARCHAR,
    DataType.TEXT,
    DataType.JSON,
    DataType.GEOMETRY,
    DataType.TIMESTAMPTZ,
)
ARRAY_TYPES = SCALAR_TYPES[:8]
INTEGER_BITS = {DataType.INT8: 8, DataType.INT16: 16, DataType.INT32: 32, DataType.INT64: 64}


@dataclass(frozen=True)
class ScalarField:
    """Describe a scalar or scalar-array fixture field and its schema options."""

    name: str
    dtype: DataType
    nullable: bool
    element_type: DataType | None = None

    @property
    def options(self):
        """Build the schema keyword arguments for this field, including nullable and type limits."""
        options = {"nullable": self.nullable}
        if self.dtype == DataType.ARRAY:
            options.update(element_type=self.element_type, max_capacity=8)
        if self.dtype == DataType.VARCHAR or self.element_type == DataType.VARCHAR:
            options["max_length"] = 64
        return options


def scalar_fields(group):
    """Required/nullable pairs share one schema; no layout or null-ratio product."""
    assert group in ("scalar", "array"), group
    return [
        ScalarField(
            f"{dtype.name.lower()}_{'null' if nullable else 'req'}",
            DataType.ARRAY if group == "array" else dtype,
            nullable,
            dtype if group == "array" else None,
        )
        for dtype in (ARRAY_TYPES if group == "array" else SCALAR_TYPES)
        for nullable in (False, True)
    ]


def _scalar_value(dtype, case, pk):
    """Generate one of eight input patterns for the given scalar type and PK."""
    if dtype == DataType.BOOL:
        return case % 2 == 0
    if dtype in INTEGER_BITS:
        bits = INTEGER_BITS[dtype]
        return [0, -1, -(2 ** (bits - 1)), 2 ** (bits - 1) - 1, 1, 3, -7, 2 ** (bits - 2) + 1][case]
    if dtype in (DataType.FLOAT, DataType.DOUBLE):
        precision = np.float32 if dtype == DataType.FLOAT else np.float64
        bounds = np.finfo(precision)
        return float(precision([0, -1.25, 0.1, -0.1, bounds.tiny, bounds.max, -bounds.max, 3.5][case]))
    if dtype in (DataType.VARCHAR, DataType.TEXT):
        # Distinct ASCII samples expose swaps between VARCHAR and TEXT columns.
        ascii_sample = "ascii_text" if dtype == DataType.TEXT else "ascii"
        return ["", ascii_sample, "中文a", "🙂", "a" * 64, "中" * 20 + "🙂", 'quote"slash\\', f"row_{pk}"][case]
    if dtype == DataType.JSON:
        return [
            {},
            {"row": pk},
            {"nested": {"value": None, "flag": False}},
            {"items": [3, 1, 3, None]},
            {"text": "中文🙂"},
            {"empty": [], "object": {}},
            {"fraction": 1.25, "zero": 0},
            {"row": pk, "mixed": [True, "a", {"x": -1}]},
        ][case]
    if dtype == DataType.GEOMETRY:
        return [
            f"POINT ({pk} 1)",
            f"LINESTRING ({pk} 0, {pk + 1} 1, {pk + 2} 0)",
            f"POLYGON (({pk} 0, {pk + 1} 0, {pk + 1} 1, {pk} 1, {pk} 0))",
        ][case % 3]
    assert dtype == DataType.TIMESTAMPTZ, dtype
    return [
        "2024-01-01T00:00:00Z",
        "2024-01-01T08:00:00+08:00",
        "2023-12-31T19:00:00-05:00",
        "2024-02-29T12:34:56.123456Z",
        "1970-01-01T00:00:00Z",
        "2025-01-01T00:00:00.000001Z",
        "2025-01-01T00:00:00.999999Z",
        "2000-01-01T00:00:00Z",
    ][case]


def scalar_rows(fields):
    """Eight value patterns, four rows each; staggered NULLs leave every pattern visible."""
    rows = []
    for pk in range(32):
        row = {"id": pk, "vec": [(pk * 32 + j) / 4096 for j in range(32)]}
        for index, field in enumerate(fields):
            if field.nullable and (pk + index // 2) % 4 == 0:
                row[field.name] = None
                continue
            # Use different same-PK payloads so a field swap cannot pass readback.
            case = pk // 4
            if field.nullable:
                case = (case + 1) % 8
            if field.dtype == DataType.ARRAY:
                # Include empty, single, repeated, unordered and full-capacity lists.
                indices = [[], [0], [5, 4, 5], list(range(8)), [2, 3], [1, 1], [7, 6, 0], [4, 0]][case]
                row[field.name] = [_scalar_value(field.element_type, i, pk) for i in indices]
            else:
                row[field.name] = _scalar_value(field.dtype, case, pk)
        rows.append(row)
    for required, optional in zip(fields[::2], fields[1::2], strict=True):
        assert any(row[optional.name] is not None and row[required.name] != row[optional.name] for row in rows), (
            required.name,
            optional.name,
        )
    random.shuffle(rows)
    return rows


def _utc(value):
    """Parse a timezone-aware TIMESTAMPTZ string and return the corresponding UTC datetime."""
    assert isinstance(value, str), value
    timestamp = datetime.fromisoformat(value.replace("Z", "+00:00"))
    assert timestamp.tzinfo is not None, value
    return timestamp.astimezone(UTC)


def _assert_value(actual, expected, dtype):
    """Compare a returned scalar against the input truth using type-specific equality."""
    if expected is None:
        assert actual is None, (actual, expected)
    elif dtype == DataType.BOOL:
        assert type(actual) is bool and actual is expected, (actual, expected)
    elif dtype in INTEGER_BITS:
        assert type(actual) is int and actual == expected, (actual, expected)
    elif dtype in (DataType.FLOAT, DataType.DOUBLE):
        assert isinstance(actual, (float, np.floating)) and math.isfinite(actual), actual
        # Only round input truth; rounding the returned value could conceal corruption.
        truth = float(np.float32(expected)) if dtype == DataType.FLOAT else float(expected)
        assert float(actual) == truth, (actual, truth)
    elif dtype == DataType.JSON:
        assert type(actual) is type(expected), (actual, expected)
        if isinstance(expected, dict):
            assert actual.keys() == expected.keys(), (actual, expected)
            for key, value in expected.items():
                _assert_value(actual[key], value, dtype)
        elif isinstance(expected, list):
            assert len(actual) == len(expected), (actual, expected)
            for value, truth in zip(actual, expected, strict=True):
                _assert_value(value, truth, dtype)
        else:
            assert actual == expected, (actual, expected)
    elif dtype == DataType.GEOMETRY:
        assert isinstance(actual, str) and wkt.loads(actual).equals(wkt.loads(expected)), (actual, expected)
    elif dtype == DataType.TIMESTAMPTZ:
        assert _utc(actual) == _utc(expected), (actual, expected)
    else:
        assert dtype in (DataType.VARCHAR, DataType.TEXT), dtype
        assert isinstance(actual, str) and actual == expected, (actual, expected)


def assert_scalar_rows(actual, expected, fields, projection):
    """Exact PK set, projection, NULLs and values; never infer truth from source output."""
    assert len(actual) == len(expected), (len(actual), len(expected))
    assert len({row["id"] for row in actual}) == len(actual), "Duplicate query PKs"
    assert {row["id"] for row in actual} == set(expected), "Wrong query PKs"
    selected = {field.name: field for field in fields if field.name in projection}
    for row in actual:
        assert set(row) == set(projection), (set(row), projection)
        truth = expected[row["id"]]
        assert type(row["id"]) is int
        np.testing.assert_array_equal(np.asarray(row["vec"]), truth["vec"])
        for name, field in selected.items():
            value, original = row[name], truth[name]
            if original is not None and field.dtype == DataType.ARRAY:
                assert isinstance(value, list) and len(value) == len(original), (name, value, original)
                for item, wanted in zip(value, original, strict=True):
                    _assert_value(item, wanted, field.element_type)
            else:
                _assert_value(value, original, field.dtype)


def scalar_filters(fields, expected):
    """Filter expressions plus independent input-derived PK sets."""
    for field in fields:
        name, dtype = field.name, field.dtype
        if dtype == DataType.TEXT:
            # Text fields cannot be used in ordinary expressions, including IS NULL.
            continue
        for is_null in (True, False):
            yield (
                f"{name} is {'null' if is_null else 'not null'}",
                {pk for pk, row in expected.items() if (row[name] is None) == is_null},
            )
        if dtype in INTEGER_BITS or dtype in (DataType.FLOAT, DataType.DOUBLE):
            yield f"{name} > 0", {pk for pk, row in expected.items() if row[name] is not None and row[name] > 0}
        elif dtype in (DataType.BOOL, DataType.VARCHAR):
            value = False if dtype == DataType.BOOL else ""
            yield f"{name} == {json.dumps(value)}", {pk for pk, row in expected.items() if row[name] == value}
        elif dtype == DataType.ARRAY:
            value = _scalar_value(field.element_type, 0, 0)
            yield (
                f"array_contains({name}, {json.dumps(value)})",
                {pk for pk, row in expected.items() if row[name] is not None and value in row[name]},
            )


# FN-15 text fixtures and read-only evidence from exact snapshot manifests.


def inspect_snapshot_lob_inventory(store, bucket, uri, fields, case_id="SI-FN-17"):
    """Prove real registered TEXT LOB objects without decoding private data encodings.

    This is the ownership case's fixture check. Exact logical TEXT values are
    checked separately through query before and after deleting the export.
    SI-FN-15 checks per-row inline/reference encoding in the Agentic L3 regression.
    """
    metadata, segments, deletes, _ = read_snapshot_partition_inventory(store, bucket, uri, case_id=case_id)
    assert metadata["layout"] in ("SnapshotLayoutReferenced", 1)
    assert not deletes, f"{case_id} requires a source without L0 deletes"
    manifests = snapshot_manifest_versions(metadata)
    names = {fields[name]["field_id"]: name for name in ("text_a", "text_b")}
    assert len(names) == 2
    evidence = {name: set() for name in names.values()}
    for segment in segments:
        base, version = manifests[segment["segment_id"]]
        records = list(
            fastavro.reader(io.BytesIO(object_bytes(store, bucket, f"{base}/_metadata/manifest-{version}.avro")))
        )
        assert len(records) == 1
        lob_root = base.rsplit("/", 1)[0] + "/lobs/"
        seen = set()
        for entry in records[0].get("lob_files", []):
            field_id, path = entry["field_id"], entry["path"]
            assert field_id in names, "Unexpected registered LOB field"
            assert path and "://" not in path and ".." not in path.split("/")
            key = path if path.startswith(lob_root) else lob_root + path
            assert key.startswith(f"{lob_root}{field_id}/_data/"), "LOB object is outside its field namespace"
            assert key not in seen, "Duplicate manifest LOB registration"
            seen.add(key)
            assert 0 < entry["valid_rows"] <= entry["total_rows"], "LOB registration has no valid rows"
            assert store.stat_object(bucket, key).size > 0, "Registered LOB object is empty"
            evidence[names[field_id]].add(key)
    assert all(evidence.values()), f"{case_id} requires actual LOB objects in both TEXT columns"
    return {name: sorted(keys) for name, keys in evidence.items()}
