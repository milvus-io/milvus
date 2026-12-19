"""Scalar-only collections. Run with the Milvus Python client E2E suite."""

import asyncio
import json
import os
import re
import time
import traceback
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack, closing
from threading import Barrier
from unittest.mock import patch
from urllib.parse import urlsplit
from uuid import uuid4

import pyarrow as pa
import pyarrow.parquet as pq
import pymilvus
import pytest
import requests
from base.client_v2_base import TestMilvusClientV2Base
from common import common_func as cf
from common.common_type import CaseLabel
from common.external_table_common import (
    REFRESH_TIMEOUT,
    build_external_source,
    build_external_spec,
    cleanup_minio_prefix,
    upload_parquet,
)
from common.external_table_fixtures import minio_env as minio_env
from milvus_client.test_milvus_client_external_table import ExternalTableTestBase
from pymilvus import (
    AnnSearchRequest,
    AsyncMilvusClient,
    Collection,
    DataType,
    MilvusException,
    RRFRanker,
    connections,
)
from pymilvus.client.types import LoadState
from pymilvus.exceptions import ParamError, PrimaryKeyException, SchemaNotReadyException
from pymilvus.grpc_gen import common_pb2


def assert_no_vector_error(exc, name):
    assert exc.code == 1100, exc
    assert f"collection {name} has no vector field, search is not supported" in exc.message


def missing_evidence(reason):
    """An explicitly requested acceptance run must not pass with missing observations."""
    if os.getenv("VECTORLESS_REQUIRE_EVIDENCE") == "1":
        pytest.fail(reason)
    pytest.skip(reason)


def evidence_setting(key):
    """Ordinary CI has SDK access. Diagnostic runs can require all additional evidence."""
    value = os.getenv(key)
    if os.getenv("VECTORLESS_REQUIRE_EVIDENCE") == "1" and not value:
        pytest.fail(f"Missing required evidence setting: {key}")
    return value


def check_versions(server=None):
    sdk_pin = evidence_setting("VECTORLESS_EXPECTED_SDK_VERSION")
    if sdk_pin is not None:
        assert pymilvus.__version__ == sdk_pin
    if server is not None:
        server_pin = evidence_setting("VECTORLESS_EXPECTED_SERVER_VERSION")
        if server_pin is not None:
            assert server == server_pin


def record_index_baseline(client, record_property):
    server = client.get_server_version(detail=True)
    commit = server["git_commit"]
    record_property("server_commit", commit)


def read_rows(client, name, fields, expr="id >= 0"):
    rows = client.query(name, filter=expr, output_fields=fields, consistency_level="Strong")
    return sorted(rows, key=lambda row: row["id"])


INDEX_ROWS = max(3000, int(os.environ.get("MILVUS_INDEX_MIN_ROWS", "3000")))


def transition_rows(record_property):
    """Use the live index threshold for acceptance, with the ordinary 3,000-row CI baseline."""
    uri = evidence_setting("MILVUS_MANAGEMENT_URI")
    if not uri:
        record_property("index_row_baseline", INDEX_ROWS)
        return INDEX_ROWS
    key = "indexCoord.segment.minSegmentNumRowsToEnableIndex"
    response = requests.get(uri.rstrip("/") + "/management/config/get", params={"keys": key}, timeout=10)
    response.raise_for_status()
    configs = {item["key"]: item["value"] for item in response.json()["configs"]}
    threshold = int(configs[key])
    assert threshold >= 0
    record_property("index_threshold", threshold)
    return max(3000, threshold, int(os.getenv("MILVUS_INDEX_MIN_ROWS", "3000")))


class VectorlessTestBase(TestMilvusClientV2Base):
    """Mutable collections use per-test teardown. Only immutable baselines may be shared."""

    @pytest.fixture(scope="class")
    def readonly_table(self):
        """Cache names per xdist worker. Method teardown can invalidate client connections."""
        names = {}

        def drop(name):
            with closing(self._client()) as client:
                if client.has_collection(name, timeout=30):
                    client.drop_collection(name, timeout=30)

        with ExitStack() as cleanup:

            def get(rows):
                client = self._client()
                key = tuple((row["id"], row["score"], row["tag"]) for row in rows)
                if key not in names:
                    name = f"vectorless_read_{uuid4().hex}"
                    cleanup.callback(drop, name)
                    self._create(client, name, force_teardown=False)
                    if rows:
                        assert client.insert(name, rows)["insert_count"] == len(rows)
                        client.flush(name)
                    client.load_collection(name)
                    names[key] = name
                return client, names[key]

            yield get

    def _create_for_test(self, client, name, *, force_teardown=True, **options):
        # The server may have created the collection even when the RPC times out.
        if force_teardown:
            self.tear_down_collection_names.append(name)
        return self.create_collection(client, name, force_teardown=False, **options)

    def _create(self, client, name, *, dynamic=False, indexed=False, **options):
        schema = client.create_schema(auto_id=False, enable_dynamic_field=dynamic)
        schema.add_field("id", DataType.INT64, is_primary=True)
        schema.add_field("score", DataType.INT32, nullable=True)
        schema.add_field("tag", DataType.VARCHAR, max_length=32)
        indexes = None
        if indexed:
            indexes = client.prepare_index_params()
            indexes.add_index("score", index_type="INVERTED")
        self._create_for_test(client, name, schema=schema, index_params=indexes, consistency_level="Strong", **options)

    def _check_sealed_index(self, client, name, field, total, historical_ids=()):
        segments = self.wait_for_compaction_eligible_segments(
            client, name, 1, poll_interval=0.15, expected_rows=total, index_name=field, timeout=180
        )
        targets = [seg for seg in segments if seg.segment_id not in historical_ids]
        assert targets and all(seg.num_rows >= INDEX_ROWS for seg in targets), segments
        print(
            "Indexed sealed segments",
            [(seg.segment_id, seg.num_rows) for seg in segments],
            client.describe_index(name, field),
        )


class TestVectorlessLifecycle(VectorlessTestBase):
    @staticmethod
    def _baseline_rows():
        return [{"id": i, "score": i, "tag": "stable"} for i in range(10)]

    @pytest.mark.tags(CaseLabel.L0)
    def test_mixed_segments_delete_and_reload(self, record_property):
        """F01. Read every scalar value across two write batches, mutations and reload."""
        client = self._client()
        name = cf.gen_collection_name_by_testcase_name()
        self._create(client, name)
        description = client.describe_collection(name)
        record_property("initial_schema", repr(description))
        fields = description["fields"]
        assert {f["name"]: DataType(f["type"]) for f in fields} == {
            "id": DataType.INT64,
            "score": DataType.INT32,
            "tag": DataType.VARCHAR,
        }
        assert [f["name"] for f in fields if f.get("is_primary")] == ["id"]
        assert client.list_indexes(name) == []
        assert client.get_load_state(name)["state"] == LoadState.NotLoad
        rows = [{"id": i, "score": i % 11, "tag": f"tag_{i}"} for i in range(3000)]
        fields = ["id", "score", "tag"]
        client.insert(name, rows[:2400])
        client.flush(name)
        client.insert(name, rows[2400:])
        client.load_collection(name)
        assert client.get_load_state(name)["state"] == LoadState.Loaded
        sealed = client.query(name, filter="id >= 0", output_fields=["id"], ignore_growing=True)
        assert sorted(r["id"] for r in sealed) == list(range(2400))
        assert client.query(name, output_fields=["count(*)"], consistency_level="Strong") == [{"count(*)": 3000}]
        with pytest.raises(MilvusException) as rejection:
            client.search(name, data=[[1.0, 0.0]], limit=1)
        assert_no_vector_error(rejection.value, name)
        assert read_rows(client, name, fields, "score == 3") == [r for r in rows if r["score"] == 3]
        assert (
            sorted(client.get(name, ids=[2399, 2400], output_fields=fields), key=lambda r: r["id"]) == rows[2399:2401]
        )
        batch_size = 127
        with closing(client.query_iterator(name, batch_size=batch_size, output_fields=fields)) as iterator:
            seen = []
            while batch := iterator.next():
                assert len(batch) <= batch_size
                seen.extend(batch)
                assert len(seen) <= len(rows)
        assert sorted(seen, key=lambda r: r["id"]) == rows
        rows[999] = {"id": 999, "score": -1, "tag": "updated"}
        assert client.upsert(name, rows[999:1000])["upsert_count"] == 1
        assert client.delete(name, filter="id < 200")["delete_count"] == 200
        for reload in (False, True):
            if reload:
                client.release_collection(name)
                client.load_collection(name)
            assert client.get_load_state(name)["state"] == LoadState.Loaded
            assert not read_rows(client, name, fields, "id < 200")
            assert client.query(name, output_fields=["count(*)"]) == [{"count(*)": 2800}]
            assert read_rows(client, name, fields) == rows[200:]

    @pytest.mark.tags(CaseLabel.L1)
    def test_concurrent_strong_get_and_query_after_delete(self):
        """F01 supplemental. Concurrent Strong Get and Query agree after Delete."""
        client = self._client()
        name = cf.gen_collection_name_by_testcase_name()
        self._create(client, name, shards_num=1)
        rows = [{"id": i, "score": i % 3, "tag": f"tag_{i}"} for i in range(20)]
        ids = [row["id"] for row in rows]
        fields = ["id", "score", "tag"]
        assert client.insert(name, rows[:12], timeout=20)["insert_count"] == 12
        client.flush(name, timeout=30)
        client.load_collection(name, timeout=30)
        assert client.insert(name, rows[12:], timeout=20)["insert_count"] == 8

        def get_rows():
            return sorted(
                client.get(name, ids=ids, output_fields=fields, consistency_level="Strong", timeout=10),
                key=lambda row: row["id"],
            )

        def query_rows():
            return sorted(
                client.query(name, filter="id >= 0", output_fields=fields, consistency_level="Strong", timeout=10),
                key=lambda row: row["id"],
            )

        assert get_rows() == query_rows() == rows
        client.delete(name, filter="id < 16 and id % 2 == 0", timeout=20)
        expected = [row for row in rows if row["id"] >= 16 or row["id"] % 2]
        read_gate = Barrier(2, timeout=10)

        def read_after_delete(read):
            read_gate.wait()
            return read()

        with ThreadPoolExecutor(max_workers=2) as executor:
            point_reads = executor.submit(read_after_delete, get_rows)
            filtered_reads = executor.submit(read_after_delete, query_rows)
            assert point_reads.result(timeout=25) == expected
            assert filtered_reads.result(timeout=25) == expected

    @staticmethod
    def _priority_request(client, name, entry, malformed=False):
        data = [[7.0, 0.0]]
        limit = -1 if malformed else 1
        if entry == "iterator":
            with closing(
                client.search_iterator(name, data=data, batch_size=limit, search_params={"metric_type": "L2"})
            ) as iterator:
                iterator.next()
        elif entry == "hybrid":
            req = AnnSearchRequest(data, "", {"metric_type": "L2", "params": {}}, 1)
            client.hybrid_search(name, [req], RRFRanker(), limit=limit)
        else:
            client.search(name, limit=limit, **({"ids": [7]} if entry == "ids" else {"data": data}))

    @pytest.mark.tags(CaseLabel.L0)
    def test_search_error_priority(self, readonly_table, record_property):
        """F02. Reject malformed arguments locally and unknown collections before the scalar schema gate."""
        client, name = readonly_table(self._baseline_rows())
        absent = f"absent_{uuid4().hex}"
        for entry in ("search", "ids", "hybrid", "iterator"):
            with pytest.raises(ParamError) as invalid:
                self._priority_request(client, name, entry, malformed=True)
            assert invalid.value.code == 1
            assert ("batch size" if entry == "iterator" else "limit") in invalid.value.message.lower()
            with pytest.raises(MilvusException) as missing:
                self._priority_request(client, absent, entry)
            assert missing.value.code == 100 and absent in missing.value.message, missing.value
            record_property("search_priority", repr((entry, invalid.value.code, missing.value.code)))
        assert read_rows(client, name, ["id", "score", "tag"]) == self._baseline_rows()

    @pytest.mark.tags(CaseLabel.L0)
    @pytest.mark.parametrize("populated", [False, True], ids=["empty", "nonempty"])
    def test_search_entry_points(self, populated, readonly_table):
        """
        target: reject vector search on empty and populated scalar collections
        method: send vector, iterator, implicit-field ID and hybrid search requests
        expected: each request returns the no-vector-field error
        """
        client, name = readonly_table(self._baseline_rows() if populated else [])
        with pytest.raises(MilvusException) as error:
            client.search(name, ids=[7], limit=1)
        assert_no_vector_error(error.value, name)
        for options in ({}, {"anns_field": "emb"}):
            with pytest.raises(MilvusException) as error:
                client.search(name, data=[[1.0, 0.0]], limit=1, **options)
            assert_no_vector_error(error.value, name)
            with pytest.raises(MilvusException) as error:
                with closing(
                    client.search_iterator(
                        name, data=[[1.0, 0.0]], batch_size=1, search_params={"metric_type": "L2"}, **options
                    )
                ) as iterator:
                    iterator.next()
            assert_no_vector_error(error.value, name)
            req = AnnSearchRequest([[1.0, 0.0]], options.get("anns_field", ""), {"metric_type": "L2", "params": {}}, 1)
            with pytest.raises(MilvusException) as error:
                client.hybrid_search(name, [req], RRFRanker(), limit=1)
            assert_no_vector_error(error.value, name)
        assert read_rows(client, name, ["id", "score", "tag"]) == (self._baseline_rows() if populated else [])

    @pytest.mark.tags(CaseLabel.L0)
    @pytest.mark.parametrize("populated", [False, True], ids=["empty", "nonempty"])
    def test_search_by_id_with_unknown_ann_field(self, populated, readonly_table):
        """An explicit field must not bypass the scalar schema gate (Milvus #56187)."""
        client, name = readonly_table(self._baseline_rows() if populated else [])
        with pytest.raises(MilvusException) as error:
            client.search(name, ids=[7], anns_field="emb", limit=1)
        assert_no_vector_error(error.value, name)

    @pytest.mark.tags(CaseLabel.L1)
    @pytest.mark.parametrize("indexed", [False, True], ids=["no_index", "inverted"])
    def test_scalar_sort_aggregate_null(self, indexed):
        """F03. Use the same NULL, ordering and grouping oracle on both load paths."""
        client = self._client()
        name = cf.gen_collection_name_by_testcase_name()
        schema = client.create_schema(auto_id=False, enable_dynamic_field=False)
        schema.add_field("id", DataType.INT64, is_primary=True)
        schema.add_field("score", DataType.INT32, nullable=True)
        schema.add_field("grp", DataType.VARCHAR, max_length=32)
        self._create_for_test(client, name, schema=schema, num_shards=1, consistency_level="Strong")
        assert client.get_load_state(name)["state"] == LoadState.NotLoad
        assert client.list_indexes(name) == []
        rows = [
            {"id": i, "score": s, "grp": t}
            for i, s, t in [(3, 20, "A"), (2, 20, "A"), (1, 10, "A"), (4, 100, "B"), (5, None, "B"), (6, 0, "B")]
        ]
        rows.extend({"id": i, "score": -1, "grp": "padding"} for i in range(7, INDEX_ROWS + 2))
        client.insert(name, rows)
        client.flush(name)
        segments = self.wait_for_compaction_eligible_segments(
            client, name, 1, poll_interval=0.15, expected_rows=len(rows), timeout=120
        )
        assert any(seg.num_rows >= INDEX_ROWS for seg in segments), segments
        if indexed:
            indexes = client.prepare_index_params()
            indexes.add_index("score", index_type="INVERTED")
            client.create_index(name, indexes)
            self._check_sealed_index(client, name, "score", len(rows))
            assert self.wait_for_index_ready(client, name, "score", timeout=120)
            index = client.describe_index(name, "score")
            assert index["field_name"] == "score" and index["state"] == "Finished", index
            assert index["index_type"] == "INVERTED", index
        client.load_collection(name)
        for reload in (False, True):
            if reload:
                client.release_collection(name)
                client.load_collection(name)
            assert client.get_load_state(name)["state"] == LoadState.Loaded
            assert read_rows(client, name, ["id", "score", "grp"]) == sorted(rows, key=lambda row: row["id"])
            for expr, expected in [("score is null", [5]), ("score is not null", [1, 2, 3, 4, 6]), ("score == 0", [6])]:
                assert read_rows(client, name, ["id"], f"id <= 6 and ({expr})") == [{"id": i} for i in expected]
            # A fixed primary-key tie break must not pass when the secondary direction changes.
            for direction, expected_ids in (("asc", [2, 3]), ("desc", [3, 2])):
                result = client.query(
                    name,
                    filter='grp == "A"',
                    output_fields=["id", "score"],
                    order_by=["score:desc", f"id:{direction}"],
                    limit=2,
                    consistency_level="Strong",
                )
                assert result == [{"id": pk, "score": 20} for pk in expected_ids], (direction, result)
            result = client.query(
                name,
                filter="id <= 6",
                group_by_fields=["grp"],
                consistency_level="Strong",
                output_fields=["grp", "sum(score)", "count(*)", "count(score)"],
            )
            assert sorted(result, key=lambda row: row["grp"]) == [
                {"grp": "A", "sum(score)": 50, "count(*)": 3, "count(score)": 3},
                {"grp": "B", "sum(score)": 100, "count(*)": 3, "count(score)": 2},
            ]
        result = client.query(
            name,
            filter='grp == "A"',
            group_by_fields=["grp"],
            consistency_level="Strong",
            output_fields=["grp", "sum(score)", "count(*)"],
        )
        assert result == [{"grp": "A", "sum(score)": 50, "count(*)": 3}]
        assert client.query(name, filter='grp == "A"', output_fields=["count(*)"], consistency_level="Strong") == [
            {"count(*)": 3}
        ]

    @pytest.mark.tags(CaseLabel.L1)
    def test_nullable_int64_filter_before_and_after_index(self):
        """F03. Distinguish NULL from zero before indexing, after indexing and after reload."""
        client = self._client()
        name = cf.gen_collection_name_by_testcase_name()
        schema = client.create_schema(auto_id=False, enable_dynamic_field=False)
        schema.add_field("id", DataType.INT64, is_primary=True)
        schema.add_field("value", DataType.INT64, nullable=True)
        self._create_for_test(client, name, schema=schema, consistency_level="Strong")
        rows = [{"id": i, "value": value} for i, value in enumerate([None, 0, 7], 1)]
        padding = [{"id": i, "value": -1} for i in range(4, INDEX_ROWS + 1)]
        client.insert(name, rows + padding)
        client.flush(name)
        client.load_collection(name)

        def verify():
            for expr, expected in [
                ("value is null", rows[:1]),
                ("value is not null", rows[1:]),
                ("value == 0", rows[1:2]),
            ]:
                assert read_rows(client, name, ["id", "value"], f"id <= 3 and ({expr})") == expected

        assert client.list_indexes(name) == []
        verify()
        client.release_collection(name)
        indexes = client.prepare_index_params()
        indexes.add_index("value", index_type="INVERTED")
        client.create_index(name, indexes)
        self._check_sealed_index(client, name, "value", INDEX_ROWS)
        assert self.wait_for_index_ready(client, name, "value", timeout=120)
        client.load_collection(name)
        verify()
        client.release_collection(name)
        client.load_collection(name)
        verify()

    @pytest.mark.tags(CaseLabel.L1)
    def test_json_key_null_and_array_index(self, record_property):
        """F03/F04. Compare exact projections before indexing, after indexing and after reload."""
        client = self._client()
        name = cf.gen_collection_name_by_testcase_name()
        schema = client.create_schema(auto_id=False, enable_dynamic_field=False)
        schema.add_field("id", DataType.INT64, is_primary=True)
        schema.add_field("payload", DataType.JSON)
        self._create_for_test(client, name, schema=schema, num_shards=1, consistency_level="Strong")
        values = [{}, {"arr": None}, {"arr": []}, {"arr": [None, None]}, {"arr": [7, 8]}]
        rows = [{"id": i, "payload": value} for i, value in enumerate(values, 1)]
        client.insert(name, rows + [{"id": i, "payload": {"arr": [0]}} for i in range(6, INDEX_ROWS + 1)])
        client.flush(name)
        client.load_collection(name)
        # Json::exist excludes recursively empty values. Nested IS NULL is NOT EXISTS.
        predicates = {
            'exists payload["arr"]': [5],
            'payload["arr"] is null': [1, 2, 3, 4],
            'payload["arr"] is not null': [5],
            'payload["arr"][0] == 7': [5],
            'json_contains(payload["arr"], 8)': [5],
        }
        for stage in ("raw", "indexed", "reloaded"):
            if stage == "raw":
                assert client.list_indexes(name) == []
            else:
                client.release_collection(name)
                if stage == "indexed":
                    idx = client.prepare_index_params()
                    idx.add_index(
                        "payload",
                        index_name="arr_idx",
                        index_type="INVERTED",
                        params={"json_cast_type": "ARRAY_DOUBLE", "json_path": "payload['arr']"},
                    )
                    client.create_index(name, idx)
                    assert self.wait_for_index_ready(client, name, "arr_idx", timeout=180)
                info = client.describe_index(name, "arr_idx")
                assert info["index_type"] == "INVERTED" and info["state"] == "Finished", info
                assert info["field_name"] == "payload" and info["index_name"] == "arr_idx", info
                assert info["json_path"] in ("payload['arr']", 'payload["arr"]'), info
                assert info["json_cast_type"] == "ARRAY_DOUBLE", info
                assert info["indexed_rows"] == info["total_rows"] == INDEX_ROWS, info
                assert info["pending_index_rows"] == 0, info
                record_property(stage, repr(info))
                client.load_collection(name)
            assert read_rows(client, name, ["id", "payload"], "id <= 5") == rows
            for expr, ids in predicates.items():
                actual = read_rows(client, name, ["id", "payload"], f"id <= 5 and ({expr})")
                assert actual == [rows[pk - 1] for pk in ids], (stage, expr, actual)

    @pytest.mark.tags(CaseLabel.L1)
    def test_dynamic_array_is_scalar(self):
        """F04. Insert and replace an undeclared vector-shaped JSON array."""
        client = self._client()
        name = cf.gen_collection_name_by_testcase_name()
        self._create(client, name, dynamic=True)
        client.load_collection(name)
        for write, score, array in [(client.insert, 7, [0.1, 0.2]), (client.upsert, 8, [0.3, 0.4])]:
            row = {"id": 1, "score": score, "tag": "A", "emb": array}
            write(name, [row])
            assert read_rows(client, name, list(row)) == [row]
        fields = client.describe_collection(name)["fields"]
        assert "emb" not in {f["name"] for f in fields}
        with pytest.raises(MilvusException) as error:
            client.search(name, data=[[1.0, 0.0]], anns_field="emb", limit=1)
        assert_no_vector_error(error.value, name)

    @pytest.mark.tags(CaseLabel.L0)
    def test_stable_consistency_levels(self, readonly_table):
        """Read the same flushed rows through all four explicit consistency levels."""
        rows = self._baseline_rows()
        client, name = readonly_table(rows)
        # Flushed rows alone cannot distinguish an explicit level from the collection default.
        stub = client._get_connection()._stub
        for level in ("Strong", "Bounded", "Session", "Eventually"):
            with patch.object(stub, "Query", wraps=stub.Query) as query:
                result = client.query(name, filter="id >= 0", output_fields=list(rows[0]), consistency_level=level)
            assert query.called, level
            for call in query.call_args_list:
                rpc = call.args[0]
                assert rpc.collection_name == name
                assert not rpc.use_default_consistency, level
                assert rpc.consistency_level == common_pb2.ConsistencyLevel.Value(level), level
            assert sorted(result, key=lambda row: row["id"]) == rows, level

    @pytest.mark.tags(CaseLabel.L1)
    def test_sdk_readonly_baseline(self, readonly_table):
        """C02. Check exact IDs, projections, count and iterator completeness on shared scalar data."""
        rows = self._baseline_rows()
        client, name = readonly_table(rows)
        fields = list(rows[0])
        assert read_rows(client, name, fields, "score >= 5") == rows[5:]
        selected = client.get(name, ids=[0, 7, 9], output_fields=fields, consistency_level="Strong")
        assert sorted(selected, key=lambda r: r["id"]) == [rows[i] for i in (0, 7, 9)]
        assert client.query(name, filter="score >= 5", output_fields=["count(*)"], consistency_level="Strong") == [
            {"count(*)": 5}
        ]
        seen = []
        batch_size = 3
        with closing(
            client.query_iterator(
                name, filter="id >= 0", output_fields=fields, batch_size=batch_size, consistency_level="Strong"
            )
        ) as iterator:
            while page := iterator.next():
                assert len(page) <= batch_size
                seen.extend(page)
                assert len(seen) <= len(rows)
        assert sorted(seen, key=lambda r: r["id"]) == rows

    @pytest.mark.tags(CaseLabel.L1)
    def test_nullable_json_and_query_limits(self):
        """Check NULL decoding, empty projections and pagination at either side of limit."""
        client = self._client()
        name = cf.gen_collection_name_by_testcase_name()
        schema = client.create_schema(auto_id=False, enable_dynamic_field=False)
        schema.add_field("id", DataType.INT64, is_primary=True)
        schema.add_field("payload", DataType.JSON, nullable=True)
        self._create_for_test(client, name, schema=schema, consistency_level="Strong")
        rows = [{"id": i, "payload": value} for i, value in enumerate([None, {}, {"key": 7}, {"key": 8}])]
        client.insert(name, rows)
        client.flush(name)
        client.load_collection(name)
        result = client.get(name, ids=list(range(4)), output_fields=["id", "payload"], consistency_level="Strong")
        assert sorted(result, key=lambda row: row["id"]) == rows
        batch_size = 2
        for count in (0, 2, 3, 4):
            for projection in (
                [{}, {"output_fields": ["id", "payload"]}] if count == 0 else [{"output_fields": ["id", "payload"]}]
            ):
                options = dict(filter=f"id < {count}", limit=3, consistency_level="Strong", **projection)
                result = client.query(name, **options)
                with closing(client.query_iterator(name, batch_size=batch_size, **options)) as iterator:
                    seen = []
                    while page := iterator.next():
                        assert len(page) <= batch_size
                        seen.extend(page)
                        assert len(seen) <= 3
                for actual in (result, seen):
                    assert len(actual) == len({row["id"] for row in actual}) == min(count, 3)
                    assert all(row in rows[:count] for row in actual)
                    if count <= 3:
                        assert sorted(actual, key=lambda row: row["id"]) == rows[:count]

    @pytest.mark.tags(CaseLabel.L1)
    def test_invalid_collection_names(self, record_property):
        """Isolate the full collection inventory and distinguish SDK and Proxy rejections."""
        admin = self._client()
        database = "vl_invalid_" + uuid4().hex
        try:
            admin.create_database(database, timeout=30)
            with ExitStack() as cleanup:
                client = cleanup.enter_context(closing(self._client(db_name=database, dedicated=True)))
                assert client._generate_call_context().get_db_name() == database
                invalid = cf.gen_unique_str("bad-name")

                def remove_unexpected_collection():
                    if invalid in client.list_collections(timeout=30):
                        client.drop_collection(invalid, timeout=30)

                cleanup.callback(remove_unexpected_collection)
                schema = client.create_schema(auto_id=False, enable_dynamic_field=False)
                schema.add_field("id", DataType.INT64, is_primary=True)
                schema.add_field("score", DataType.INT64)
                before = set(client.list_collections())
                assert not before
                stub = client._get_connection()._stub
                for name in ("", invalid):
                    with patch.object(stub, "CreateCollection", wraps=stub.CreateCollection) as rpc:
                        with pytest.raises(MilvusException) as failed:
                            client.create_collection(name, schema=schema)
                        calls = [call.args[0].collection_name for call in rpc.future.call_args_list]
                        after = set(client.list_collections())
                        record_property("invalid_name", repr((name, failed.value, calls, before, after)))
                        assert after == before
                        if name:
                            assert calls == [name] and failed.value.code == 1100
                            assert "Invalid collection name" in failed.value.message and name in failed.value.message
                        else:
                            assert isinstance(failed.value, ParamError) and not rpc.mock_calls
                            assert "`collection_name` value  is illegal" in failed.value.message
        finally:
            if database in admin.list_databases(timeout=30):
                admin.drop_database(database, timeout=30)


class TestVectorlessSchemaConversion(VectorlessTestBase):
    @pytest.mark.tags(CaseLabel.L1)
    def test_loaded_round_trip(self):
        """F05/F06. Keep a scalar ledger through add, index, vector search and last-field drop."""
        client = self._client()
        name = cf.gen_collection_name_by_testcase_name()
        # Step 1: Prepare a loaded scalar collection with historical data.
        self._create(client, name, indexed=True)
        old = {"id": 1, "score": 10, "tag": "before"}
        new = [{"id": i, "score": 20, "tag": "after"} for i in range(2, 2 + INDEX_ROWS)]
        client.insert(name, [old])
        client.flush(name)
        # Step 2: Add the first vector field and verify the pre-index read/write window.
        client.add_collection_field(name, field_name="emb", data_type=DataType.FLOAT_VECTOR, dim=2, nullable=True)
        assert client.get_load_state(name)["state"] == LoadState.Loaded
        assert read_rows(client, name, ["id", "emb"]) == [{"id": 1, "emb": None}]
        client.insert(name, [dict(row, emb=[float(row["id"] - 1), 0.0]) for row in new])
        client.flush(name)
        with pytest.raises(MilvusException) as error:
            client.search(name, data=[[1.0, 0.0]], anns_field="emb", limit=2)
        assert error.value.code == 2027 and "field index of the field: emb is not loaded" in error.value.message
        victim = {"id": INDEX_ROWS + 2, "score": 0, "tag": "delete-in-2027"}
        client.insert(name, [dict(victim, emb=None)])
        assert list(client.get(name, ids=[victim["id"]], output_fields=list(victim), consistency_level="Strong")) == [
            victim
        ]
        old = dict(old, score=1999)
        assert client.upsert(name, [dict(old, emb=None)])["upsert_count"] == 1
        assert client.delete(name, ids=[victim["id"]])["delete_count"] == 1
        expected = [old] + new
        gate = Barrier(2, timeout=10)

        def get_after_delete():
            gate.wait()
            ids = [row["id"] for row in expected] + [victim["id"]]
            return sorted(
                client.get(name, ids=ids, output_fields=list(old), consistency_level="Strong", timeout=30),
                key=lambda row: row["id"],
            )

        def query_after_delete():
            gate.wait()
            return read_rows(client, name, list(old))

        with ThreadPoolExecutor(max_workers=2) as pool:
            point = pool.submit(get_after_delete)
            query = pool.submit(query_after_delete)
            assert point.result(timeout=35) == query.result(timeout=35) == expected
        assert list(client.get(name, ids=[old["id"]], output_fields=["emb"], consistency_level="Strong")) == [
            {"id": old["id"], "emb": None}
        ]
        with pytest.raises(MilvusException) as still_pending:
            client.search(name, data=[[1.0, 0.0]], anns_field="emb", limit=1)
        assert still_pending.value.code == 2027

        # Step 3: Check the missing-index load error, then build the index and search.
        client.release_collection(name)
        with pytest.raises(MilvusException) as error:
            client.load_collection(name)
        assert error.value.code == 1100
        assert "there is no vector index on field: [emb], please create index firstly" in error.value.message
        assert client.get_load_state(name)["state"] == LoadState.NotLoad
        indexes = client.prepare_index_params()
        indexes.add_index("emb", index_type="FLAT", metric_type="L2")
        client.create_index(name, indexes)
        client.load_collection(name)
        hits = client.search(name, data=[[1.0, 0.0]], anns_field="emb", limit=2)
        assert len(hits) == 1, hits
        assert [hit["id"] for hit in hits[0]] == [2, 3]
        assert [hit["distance"] for hit in hits[0]] == pytest.approx([0.0, 1.0])
        # Step 4: Drop the last vector field and reconcile the scalar ledger.
        client.drop_collection_field(name, field_name="emb")
        assert client.get_load_state(name)["state"] == LoadState.Loaded
        assert {f["name"] for f in client.describe_collection(name)["fields"]} == set(old)
        assert client.list_indexes(name) == ["score"]
        with pytest.raises(MilvusException) as error:
            client.search(name, data=[[1.0, 0.0]], limit=1)
        assert_no_vector_error(error.value, name)
        assert read_rows(client, name, list(old)) == [old] + new
        client.release_collection(name)
        client.load_collection(name)
        assert read_rows(client, name, list(old)) == [old] + new

    @pytest.mark.tags(CaseLabel.L0)
    @pytest.mark.parametrize("index_type", ["FLAT", "IVF_FLAT"])
    def test_online_vector_round_trip(self, index_type, record_property, monkeypatch):
        """TC-L0-03. Exactly one load, no release during either transition."""
        client = self._client()
        name = cf.gen_collection_name_by_testcase_name()
        total = transition_rows(record_property)
        coord_log = evidence_setting("VECTORLESS_COORD_TRACE_FILE")
        access_log = evidence_setting("VECTORLESS_PROXY_ACCESS_LOG")
        record_property("transition_log_sources", repr((bool(coord_log), bool(access_log))))
        traces = {}
        if coord_log:
            with open(coord_log, encoding="utf-8") as stream:
                stream.seek(0, 2)
                coord_start = stream.tell()
        if access_log:
            with open(access_log, encoding="utf-8") as stream:
                stream.seek(0, 2)
                access_start = stream.tell()
        stage = "scalar"
        lifecycle = []
        searches = set()
        stub = client._get_connection()._stub

        def observe(method):
            original = getattr(stub, method)

            def invoke(request, *args, **kwargs):
                if request.collection_name != name:
                    return original(request, *args, **kwargs)
                if method in ("LoadCollection", "ReleaseCollection"):
                    lifecycle.append(method)
                trace = uuid4().hex
                metadata = [
                    (k, v)
                    for k, v in kwargs.get("metadata") or ()
                    if k not in ("client-request-id", "client_request_id")
                ]
                kwargs["metadata"] = [*metadata, ("client-request-id", trace)]
                record_property("transition_request", repr((stage, method, name, trace, time.time_ns())))
                response = original(request, *args, **kwargs)
                status = getattr(response, "status", response)
                traces[trace] = (stage, method, status.code)
                record_property("transition_response", repr((stage, method, trace, status.code, status.reason)))
                if method == "Search":
                    searches.add(stage)
                return response

            return invoke

        for method in ("LoadCollection", "ReleaseCollection", "Search", "Query"):
            monkeypatch.setattr(stub, method, observe(method))
        # Step 1: Load once and establish the scalar baseline.
        self._create(client, name, num_shards=1)
        client.load_collection(name)
        identity = client.describe_collection(name)["collection_id"]
        base = {"id": 0, "score": 7, "tag": "old"}
        client.insert(name, [base])
        client.flush(name)
        history = self.wait_for_compaction_eligible_segments(
            client, name, 1, poll_interval=0.15, expected_rows=1, timeout=120
        )
        probe = [1.0, 0.0, 0.0, 0.0]

        def check_stage(expected_fields, expected_rows):
            info = client.describe_collection(name)
            state = client.get_load_state(name)
            indexes = client.list_indexes(name)
            record_property("transition_schema", repr((stage, info, state, indexes)))
            assert state["state"] == LoadState.Loaded
            assert indexes == (["emb"] if stage == "searchable" else [])
            assert info["num_shards"] == 1 and len(client.list_partitions(name)) == 1
            if "emb" in expected_fields:
                emb = next(field for field in info["fields"] if field["name"] == "emb")
                assert emb["type"] == DataType.FLOAT_VECTOR and emb["nullable"] and int(emb["params"]["dim"]) == 4
            assert info["collection_id"] == identity
            assert {f["name"] for f in info["fields"]} == expected_fields
            actual = read_rows(client, name, list(base))
            record_property("transition_read", repr((stage, len(actual), actual[:1], actual[-1:])))
            assert actual == expected_rows

        check_stage(set(base), [base])
        with pytest.raises(MilvusException) as exc:
            client.search(name, data=[probe], limit=1)
        assert_no_vector_error(exc.value, name)
        # Step 2: Add the first vector field online and check the historical NULL.
        stage = "unindexed"
        client.add_collection_field(name, field_name="emb", data_type=DataType.FLOAT_VECTOR, dim=4, nullable=True)
        check_stage(set(base) | {"emb"}, [base])
        historical = client.get(name, ids=[0], output_fields=["emb"], consistency_level="Strong")
        record_property("historical_vector", repr(historical))
        assert len(historical) == 1 and historical[0]["emb"] is None
        with pytest.raises(MilvusException) as exc:
            client.search(name, data=[probe], anns_field="emb", limit=1)
        assert exc.value.code == 2027, exc.value
        assert "field index of the field" in exc.value.message and "is not loaded" in exc.value.message
        # Step 3: Build the index and verify search and scalar readback.
        rows = [{"id": i, "score": i, "tag": "new"} for i in range(1, total + 1)]
        client.insert(name, [dict(row, emb=[float(row["id"]), 0.0, 0.0, 0.0]) for row in rows])
        client.flush(name)
        idx = client.prepare_index_params()
        idx.add_index(
            "emb", index_type=index_type, metric_type="L2", params={"nlist": 1} if index_type == "IVF_FLAT" else {}
        )
        stage = "searchable"
        started = time.monotonic()
        try:
            client.create_index(name, idx)
            segments = self.wait_for_compaction_eligible_segments(
                client, name, 1, poll_interval=0.15, expected_rows=total + 1, index_name="emb", timeout=180
            )
            targets = [seg for seg in segments if seg.segment_id not in {s.segment_id for s in history}]
            record_property("indexed_segments", repr([(s.segment_id, s.num_rows, s.state_name) for s in targets]))
            assert targets and all(seg.num_rows >= total for seg in targets), segments
            if coord_log:
                with open(coord_log, encoding="utf-8") as stream:
                    stream.seek(coord_start)
                    deadline = time.monotonic() + 30
                    builds, finished = {}, set()
                    view = False
                    while not (view and all(builds.get(seg.segment_id) in finished for seg in targets)):
                        for line in stream:
                            if "type=CoordViewCreated" in line and f"_{identity}v0," in line:
                                view = True
                            if (
                                "meta update: adding segment index success" in line
                                and f"[collectionID={identity}]" in line
                                and f"[indexType={index_type}]" in line
                            ):
                                sid = int(re.search(r"segmentID=(\d+)", line)[1])
                                builds[sid] = int(re.search(r"buildID=(\d+)", line)[1])
                            if "[state=Finished]" in line and any(
                                event in line
                                for event in ("finish index task success", "update index task state success")
                            ):
                                if index_type != "FLAT" and "fake finished index success" in line:
                                    continue
                                finished.add(int(re.search(r"buildID=(\d+)", line)[1]))
                        assert time.monotonic() < deadline, (identity, view, targets, builds, finished)
                        time.sleep(0.1)
                    record_property("query_view_index_finished", repr((identity, view, builds, index_type)))
            deadline = time.monotonic() + 120
            while True:
                remaining = deadline - time.monotonic()
                assert remaining > 0, "Search was not ready within 120 seconds of index readiness"
                try:
                    result = client.search(name, data=[probe], anns_field="emb", limit=1, timeout=min(10, remaining))
                    record_property("first_search_seconds", time.monotonic() - started)
                    assert time.monotonic() <= deadline, "First search finished after the readiness deadline"
                    break
                except MilvusException as exc:
                    if exc.code != 2027:
                        raise
                    time.sleep(min(1, remaining))
        except (MilvusException, AssertionError, TimeoutError) as failure:
            record_property("search_failure", repr(failure))
            for label, observe in (
                ("load", lambda: client.get_load_state(name, timeout=5)),
                ("index", lambda: client.describe_index(name, "emb", timeout=5)),
                ("segments", lambda: client.list_persistent_segments(name, timeout=5)),
            ):
                try:
                    record_property(f"{label}_at_failure", repr(observe()))
                except MilvusException as exc:
                    record_property(f"{label}_observation_error", repr(exc))
            raise
        record_property("transition_top1", repr((probe, result)))
        assert len(result) == 1, result
        assert [hit["id"] for hit in result[0]] == [1]
        assert [hit["distance"] for hit in result[0]] == pytest.approx([0.0])
        null_hits = client.search(
            name, data=[probe], anns_field="emb", filter="id == 0", limit=1, consistency_level="Strong"
        )
        assert len(null_hits) == 1 and not null_hits[0], null_hits
        vectors = read_rows(client, name, ["id", "emb"])
        assert vectors == [{"id": 0, "emb": None}] + [
            {"id": i, "emb": [float(i), 0.0, 0.0, 0.0]} for i in range(1, total + 1)
        ]
        check_stage(set(base) | {"emb"}, [base] + rows)

        # Step 4: Drop the last vector field online and verify the final scalar state.
        stage = "dropped"
        client.drop_collection_field(name, field_name="emb")
        check_stage(set(base), [base] + rows)
        assert client.list_indexes(name) == []
        with pytest.raises(MilvusException) as exc:
            client.search(name, data=[probe], limit=1)
        assert_no_vector_error(exc.value, name)
        record_property("transition_lifecycle", repr(lifecycle))
        assert searches == {"scalar", "unindexed", "searchable", "dropped"}, searches
        assert lifecycle == ["LoadCollection"], lifecycle
        if access_log:
            with open(access_log, encoding="utf-8") as stream:
                stream.seek(access_start)
                deadline = time.monotonic() + 30
                pending = dict(traces)
                while pending:
                    for line in stream:
                        match = re.search(r"\[traceID: ([a-f0-9]{32})\]", line)
                        if not match or match[1] not in pending:
                            continue
                        phase, entry, code = pending[match[1]]
                        assert "[ACCESS]" in line and f" {entry} [status:" in line and f"[code: {code}]" in line
                        record_property("transition_proxy", repr((phase, entry, code, match[1])))
                        del pending[match[1]]
                    assert time.monotonic() < deadline, pending
                    if pending:
                        time.sleep(0.1)


class TestVectorlessCompaction(VectorlessTestBase):
    @pytest.mark.parametrize(
        "indexed,small",
        [
            pytest.param(False, False, marks=pytest.mark.tags(CaseLabel.L1)),
            pytest.param(True, False, marks=pytest.mark.tags(CaseLabel.L1)),
            pytest.param(True, True, marks=pytest.mark.tags(CaseLabel.L1)),
        ],
        ids=["ordinary", "inverted", "below_index_threshold"],
    )
    def test_mix_compaction_serving_segments(self, indexed, small, record_property):
        """F09. Require a real multi-source plan, serving target IDs, and an intact ledger."""
        chunk = INDEX_ROWS
        if small:
            uri = evidence_setting("MILVUS_MANAGEMENT_URI")
            coord_log = evidence_setting("VECTORLESS_COORD_TRACE_FILE")
            key = "indexCoord.segment.minSegmentNumRowsToEnableIndex"
            if uri:
                response = requests.get(uri.rstrip("/") + "/management/config/get", params={"keys": key}, timeout=10)
                response.raise_for_status()
                [entry] = response.json()["configs"]
                assert entry["key"] == key and not entry.get("error"), entry
                threshold = int(entry["value"])
            else:
                # Use the same Proxy metrics endpoint as the snapshot tests.
                host = urlsplit(self._connection_params()[0]).hostname
                assert host
                host = f"[{host}]" if ":" in host else host
                response = requests.get(f"http://{host}:9091/api/v1/_cluster/configs", timeout=10)
                response.raise_for_status()
                [value] = {
                    v for k, v in response.json().items() if k.lower().replace(".", "") == key.lower().replace(".", "")
                }
                threshold = int(value.split("[", 1)[0])
            if threshold <= 3:
                missing_evidence("F09 needs three nonempty inputs with a combined size below the threshold")
            chunk = min(INDEX_ROWS, (threshold - 1) // 3)
            record_property("small_index_threshold", threshold)
        client = self._client()
        name = cf.gen_collection_name_by_testcase_name()
        self._create(
            client, name, indexed=indexed, num_shards=1, properties={"collection.autocompaction.enabled": "false"}
        )
        rows = [{"id": i, "score": i % 13, "tag": f"r{i}"} for i in range(3 * chunk)]
        for start in range(0, len(rows), chunk):
            assert client.insert(name, rows[start : start + chunk])["insert_count"] == chunk
            client.flush(name)
        client.load_collection(name, replica_number=1)
        replicas = client.describe_replica(name)
        record_property("handoff_replicas", repr(replicas))
        assert len(replicas) == 1, replicas
        before = self.wait_for_compaction_eligible_segments(
            client,
            name,
            minimum_segment_count=3,
            poll_interval=0.15,
            index_name="score" if indexed and not small else None,
            timeout=180,
        )
        sources_before = {s.segment_id for s in before}
        assert read_rows(client, name, list(rows[0])) == rows
        assert client.list_indexes(name) == (["score"] if indexed else [])

        def pending():
            if not indexed:
                return 0
            return int(client.describe_index(name, "score")["pending_index_rows"])

        if not small:
            assert pending() == 0
        observed = []
        # The pending-index window may be shorter than one ordinary serving poll.
        watch_pending = indexed and not small
        deadline = time.monotonic() + 180

        def sample():
            segments = client.list_persistent_segments(name)
            persisted = {s.segment_id for s in segments}
            before_pending = pending()
            loaded = {s.segment_id for s in client.list_loaded_segments(name) if s.state_name == "Sealed"}
            observed.append((persisted, loaded, min(before_pending, pending())))
            return loaded

        job = client.compact(name)
        while True:
            sample()
            assert read_rows(client, name, list(rows[0])) == rows
            if client.get_compaction_state(job) == "Completed":
                break
            assert time.monotonic() < deadline, (job, observed[-1])
            time.sleep(0.05 if watch_pending else 0.2)
        plans = client.get_compaction_plans(job).plans
        assert any(len(plan.sources) >= 2 for plan in plans), (job, plans)
        sources = {sid for plan in plans for sid in plan.sources}
        targets = {sid for plan in plans for sid in plan.targets}
        assert targets, plans
        assert sources <= sources_before and targets.isdisjoint(sources_before), (before, plans)
        deadline = time.monotonic() + 120
        while True:
            serving = sample()
            assert read_rows(client, name, list(rows[0])) == rows
            if serving == (sources_before - sources) | targets:
                break
            assert time.monotonic() < deadline, (job, plans, serving)
            time.sleep(0.05 if watch_pending else 1)
        pending_windows = 0
        for plan in plans:
            plan_sources = set(plan.sources)
            plan_targets = set(plan.targets)
            for persisted, loaded, pending_rows in observed:
                # Collection-level pending rows can only be attributed to a single output.
                if not small and pending_rows > 0 and len(targets) == 1 and plan_targets <= persisted:
                    assert plan_targets.isdisjoint(loaded), (job, "premature handoff", plan_targets, loaded)
                    assert plan_sources <= loaded, (job, plan_sources, plan_targets, loaded)
                    pending_windows += 1
        record_property("pending_index_windows", pending_windows)
        if indexed and not small:
            record_property("pending_index_evidence", "sampled" if pending_windows else "not_observed")
        final = {seg.segment_id: seg for seg in client.list_persistent_segments(name)}
        assert all(final[target].is_sorted for target in targets), (targets, final)
        assert sum(final[target].num_rows for target in targets) == sum(
            segment.num_rows for segment in before if segment.segment_id in sources
        )
        if not small:
            assert pending() == 0
        record_property("compaction_plan", repr(plans))
        client.release_collection(name)
        client.load_collection(name, replica_number=1)
        replicas = client.describe_replica(name)
        record_property("handoff_replicas", repr(replicas))
        assert len(replicas) == 1, replicas
        assert read_rows(client, name, list(rows[0])) == rows
        if small:
            assert all(0 < final[sid].num_rows < threshold for sid in targets)
            loaded = {seg.segment_id: seg for seg in client.list_loaded_segments(name)}
            assert targets <= loaded.keys()
            assert all(loaded[sid].state_name == "Sealed" for sid in targets)
            if coord_log:
                # A logical index ID can exist even when DataCoord skips the physical build.
                skipped = {}
                finished = set()
                deadline = time.monotonic() + 30
                with open(coord_log, encoding="utf-8") as stream:
                    while not all(skipped.get(sid) in finished for sid in targets):
                        for line in stream:
                            if "segment does not need index really" in line and "[indexType=INVERTED]" in line:
                                sid = int(re.search(r"segmentID=(\d+)", line)[1])
                                if sid in targets:
                                    assert "[rowCountBelowThreshold=true]" in line
                                    assert f"[minRowsToBuildIndex={threshold}]" in line
                                    assert f"[numRows={final[sid].num_rows}]" in line
                                    skipped[sid] = int(re.search(r"taskID=(\d+)", line)[1])
                            if "fake finished index success" in line and "[state=Finished]" in line:
                                finished.add(int(re.search(r"buildID=(\d+)", line)[1]))
                        assert time.monotonic() < deadline, (targets, skipped, finished)
                        time.sleep(0.1)
                record_property("small_index_exemptions", repr(skipped))
            assert client.list_indexes(name) == ["score"]
            record_property("small_serving_targets", repr([loaded[sid] for sid in targets]))
        elif indexed and not pending_windows:
            missing_evidence("F09-A: final ledger verified, pending-index handoff window not observed")


class TestVectorlessSDK(VectorlessTestBase):
    @pytest.mark.tags(CaseLabel.L1)
    def test_orm_schema_gate(self, record_property):
        """C02. ORM refuses locally while the equivalent MilvusClient schema is accepted."""
        client = self._client()
        orm_name = cf.gen_collection_name_by_testcase_name()
        sdk_name = cf.gen_collection_name_by_testcase_name()
        assert sdk_name != orm_name

        def scalar_schema():
            schema = client.create_schema(auto_id=False, enable_dynamic_field=False)
            schema.add_field("id", DataType.INT64, is_primary=True)
            schema.add_field("score", DataType.INT32)
            return schema

        schema, sdk_schema = scalar_schema(), scalar_schema()
        assert schema.to_dict() == sdk_schema.to_dict()
        record_property("orm_schema", json.dumps(schema.to_dict(), default=str))
        record_property("sdk_schema", json.dumps(sdk_schema.to_dict(), default=str))
        record_property("sdk_version", pymilvus.__version__)
        server = client.get_server_version()
        record_property("server_version", server)
        check_versions(server)
        digest = evidence_setting("VECTORLESS_SERVER_IMAGE_DIGEST")
        if digest is not None:
            assert re.fullmatch(r"(?:[^@]+@)?sha256:[0-9a-f]{64}", digest)
            record_property("declared_image_digest", digest)
        management = evidence_setting("MILVUS_MANAGEMENT_URI")
        if management:
            flag = "common.enableCollectionWithoutVector"
            response = requests.get(
                management.rstrip("/") + "/management/config/get", params={"keys": flag}, timeout=10
            )
            response.raise_for_status()
            [entry] = [item for item in response.json()["configs"] if item["key"] == flag]
            assert entry["value"].lower() == "true" and entry["source"], entry
            record_property(flag, repr(entry))
        alias = cf.gen_unique_str("vectorless_orm")
        uri, token = self._connection_params()
        connections.connect(alias=alias, uri=uri, token=token)
        try:
            assert not client.has_collection(orm_name) and not client.has_collection(sdk_name)
            self.tear_down_collection_names.append(orm_name)
            orm_stub = connections._fetch_handler(alias)._stub
            sdk_stub = client._get_connection()._stub
            with patch.object(orm_stub, "CreateCollection", wraps=orm_stub.CreateCollection) as create:
                with pytest.raises(SchemaNotReadyException, match=r"No vector field is found\.") as refusal:
                    Collection(orm_name, schema=schema, using=alias)
                assert refusal.traceback[-1].name == "check_schema"
                record_property("orm_exception", str(refusal.value))
                record_property("orm_stack", "".join(traceback.format_tb(refusal.value.__traceback__)))
                record_property("orm_create_calls", json.dumps([call[0] for call in create.mock_calls]))
                assert not create.mock_calls, create.mock_calls
            assert not client.has_collection(orm_name)
            replies = []
            send = sdk_stub.CreateCollection.future

            def traced_create(request, *args, **kwargs):
                rpc = send(request, *args, **kwargs)
                replies.append(rpc)
                return rpc

            with patch.object(sdk_stub.CreateCollection, "future", side_effect=traced_create) as create:
                result, _ = self._create_for_test(client, sdk_name, schema=sdk_schema, consistency_level="Strong")
                requests_seen = [call.args[0].collection_name for call in create.call_args_list]
                record_property("sdk_create_calls", json.dumps(requests_seen))
                assert requests_seen == [sdk_name], requests_seen
            record_property("orm_create_rpc_count", 0)
            record_property("sdk_create_rpc_count", len(requests_seen))
            record_property("sdk_create_result", str(result))
            status = replies[0].result()
            record_property("sdk_create_status", json.dumps({"code": status.code, "reason": status.reason}))
            assert status.code == 0, status
            description = client.describe_collection(sdk_name)
            record_property("sdk_describe", json.dumps(description, default=str))
            fields = description["fields"]
            assert {f["name"]: f["type"] for f in fields} == {"id": DataType.INT64, "score": DataType.INT32}
            assert [f["name"] for f in fields if f.get("is_primary")] == ["id"]
        finally:
            connections.disconnect(alias)

    @pytest.mark.tags(CaseLabel.L1)
    @pytest.mark.parametrize("changes", [0, 1, 2], ids=["stable", "retry", "exhausted"])
    @pytest.mark.parametrize("method", ["insert", "upsert"])
    def test_schema_retry_wire_contract(self, method, changes, record_property):
        """C02. Change the schema after request serialization and preserve both server statuses."""
        client = self._client()
        server = client.get_server_version()
        check_versions(server)
        record_property("retry_versions", repr((pymilvus.__version__, server)))
        name = cf.gen_collection_name_by_testcase_name()
        self._create(client, name)
        client.load_collection(name)
        baseline = {"id": 1, "score": 1, "tag": "baseline"}
        update = dict(baseline, id=2 if method == "insert" else 1, score=2)
        client.insert(name, [baseline])
        # Seed a nonzero schema timestamp before warming the client's cache.
        client.add_collection_field(name, field_name="seed", data_type=DataType.INT64, nullable=True)
        client.upsert(name, [baseline])
        handler = client._get_connection()
        stub = handler._stub
        rpc = method.capitalize()
        send = getattr(stub, rpc)
        attempts, published, refreshes = [], [], []
        invalidate = handler._invalidate_schema
        in_ddl = False

        def observe_invalidation(collection_name, *args, **kwargs):
            if collection_name == name and not in_ddl:
                refreshes.append(len(attempts))
            return invalidate(collection_name, *args, **kwargs)

        def intercept(request, *args, **kwargs):
            nonlocal in_ddl
            if request.collection_name != name:
                return send(request, *args, **kwargs)
            if len(attempts) < changes:
                in_ddl = True
                client.add_collection_field(
                    name, field_name=f"new_{len(attempts)}", data_type=DataType.INT64, nullable=True, timeout=20
                )
                published.append(int(client.describe_collection(name)["update_timestamp"]))
                in_ddl = False
                assert request.schema_timestamp < published[-1]
            # A transport failure followed by a retry must not disappear from the attempt count.
            attempts.append((request.schema_timestamp, None, "no response"))
            response = send(request, *args, **kwargs)
            attempts[-1] = (request.schema_timestamp, response.status.code, response.status.reason)
            return response

        def check_ack(ack, pk):
            assert ack[f"{method}_count"] == 1 and list(ack["ids"]) == [pk], ack

        failure = None
        with (
            patch.object(stub, rpc, side_effect=intercept),
            patch.object(handler, "_invalidate_schema", side_effect=observe_invalidation),
        ):
            try:
                ack = getattr(client, method)(name, [update], timeout=60)
            except MilvusException as exc:
                failure = exc
            record_property("write_attempts", repr((method, attempts, published)))
            record_property("schema_invalidations", repr(refreshes))
        assert [code for _, code, _ in attempts] == ([0] if changes == 0 else [109, 109 if changes == 2 else 0]), (
            attempts
        )
        assert attempts[0][0] > 0
        if changes:
            assert refreshes == [1] and attempts[1][0] == published[0], (refreshes, attempts, published)
        else:
            assert not refreshes
        expected = [baseline] if changes == 2 else ([baseline, update] if method == "insert" else [update])
        assert read_rows(client, name, list(baseline)) == expected
        fresh = dict(baseline, id=3, score=3)
        check_ack(getattr(client, method)(name, [fresh], timeout=30), fresh["id"])
        assert read_rows(client, name, list(baseline)) == expected + [fresh]
        if changes == 2:
            assert failure is not None and failure.code == 109, failure
            assert failure.message == attempts[-1][2] and failure.message, failure
        else:
            assert failure is None, failure
            check_ack(ack, update["id"])

    @pytest.mark.asyncio
    @pytest.mark.tags(CaseLabel.L1)
    async def test_async_scalar_query_and_rejection(self):
        """C02. Async create, load, query and search use the same scalar schema contract."""
        name = cf.gen_collection_name_by_testcase_name()
        uri, token = self._connection_params()
        client = AsyncMilvusClient(uri=uri, token=token)
        try:
            schema = client.create_schema(auto_id=False, enable_dynamic_field=False)
            schema.add_field("id", DataType.INT64, is_primary=True)
            schema.add_field("score", DataType.INT32, nullable=True)
            self.tear_down_collection_names.append(name)
            await client.create_collection(name, schema=schema, consistency_level="Strong")
            rows = [{"id": i, "score": i} for i in range(10)]
            await client.load_collection(name)

            async def check_rejection():
                for field in ({}, {"anns_field": "emb"}):
                    for inputs in ({"data": [[1.0, 0.0]]}, {"ids": [7]}):
                        with pytest.raises(MilvusException) as error:
                            await client.search(name, limit=1, **inputs, **field)
                        assert_no_vector_error(error.value, name)
                    req = AnnSearchRequest([[1.0, 0.0]], field.get("anns_field", ""), {"metric_type": "L2"}, 1)
                    with pytest.raises(MilvusException) as error:
                        await client.hybrid_search(name, [req], RRFRanker(), limit=1)
                    assert_no_vector_error(error.value, name)

            async def verify_rows(expected):
                fields = ["id", "score"]
                result = await client.query(name, filter="score >= 5", output_fields=fields, consistency_level="Strong")
                assert sorted(result, key=lambda row: row["id"]) == [
                    row for row in expected if row["score"] is not None and row["score"] >= 5
                ]
                count = await client.query(name, output_fields=["count(*)"], consistency_level="Strong")
                assert count == [{"count(*)": len(expected)}] and type(count[0]["count(*)"]) is int, count
                got = await client.get(name, ids=list(range(11)), output_fields=fields, consistency_level="Strong")
                assert sorted(got, key=lambda row: row["id"]) == expected
                nulls = await client.query(
                    name, filter="score IS NULL", output_fields=fields, consistency_level="Strong"
                )
                assert sorted(nulls, key=lambda row: row["id"]) == [row for row in expected if row["score"] is None]
                # AsyncMilvusClient has no query_iterator in the reference SDK.
                pages = []
                for offset in range(0, len(expected) + 3, 3):
                    page = await client.query(
                        name,
                        filter="id >= 0",
                        output_fields=fields,
                        consistency_level="Strong",
                        offset=offset,
                        limit=3,
                        order_by_fields=["id:asc"],
                    )
                    assert page == expected[offset : offset + 3]
                    pages.extend(page)
                assert pages == expected

            def check_write(ack, operation, expected_ids):
                count = ack[f"{operation}_count"]
                assert type(count) is int and count == len(expected_ids), ack
                ids = list(ack["ids"])
                assert ids == expected_ids and all(type(pk) is int for pk in ids), ack

            async def verify_stage():
                assert (await client.get_load_state(name))["state"] == LoadState.Loaded
                await verify_rows(rows)
                await check_rejection()
                await verify_rows(rows)
                check_write(await client.upsert(name, [{"id": 7, "score": 42}]), "upsert", [7])
                await verify_rows(rows[:7] + [{"id": 7, "score": 42}] + rows[8:])
                check_write(await client.upsert(name, [rows[7]]), "upsert", [7])
                await verify_rows(rows)

            await verify_rows([])
            await check_rejection()
            await verify_rows([])
            check_write(await client.insert(name, rows), "insert", list(range(10)))
            await verify_rows(rows)
            sentinel = {"id": 10, "score": None}
            check_write(await client.insert(name, [sentinel]), "insert", [10])
            rows.append(sentinel)

            async def sealed_rows():
                result = await client.query(
                    name,
                    filter="id >= 0",
                    output_fields=["id", "score"],
                    consistency_level="Strong",
                    ignore_growing=True,
                )
                return sorted(result, key=lambda row: row["id"])

            assert not await client.list_indexes(name)
            assert await sealed_rows() == []
            await verify_stage()
            await client.flush(name)
            deadline = time.monotonic() + 120
            while (sealed := await sealed_rows()) != rows:
                assert time.monotonic() < deadline, ("Incomplete sealed handoff", sealed, rows)
                await asyncio.sleep(0.5)
            await verify_stage()
            for indexed in (False, True):
                await client.flush(name)
                await client.release_collection(name)
                if indexed:
                    idx = client.prepare_index_params()
                    idx.add_index("score", index_type="INVERTED")
                    await client.create_index(name, idx)
                await client.load_collection(name)
                assert await client.list_indexes(name) == (["score"] if indexed else [])
                await verify_stage()
            deleted = await client.delete(name, ids=[7])
            assert type(deleted["delete_count"]) is int and deleted["delete_count"] == 1, deleted
            await verify_rows(rows[:7] + rows[8:])
            null_row = {"id": 7, "score": None}
            check_write(await client.insert(name, [null_row]), "insert", [7])
            await verify_rows(rows[:7] + [null_row] + rows[8:])
        finally:
            await client.close()


class TestVectorlessSnapshot(VectorlessTestBase):
    @pytest.mark.tags(CaseLabel.L1)
    @pytest.mark.parametrize("indexed", [False, True])
    def test_snapshot_point_in_time(self, indexed, request, record_property):
        """TC-L1-13. Mutations after the snapshot must never appear after restore."""
        client = self._client()
        name = cf.gen_collection_name_by_testcase_name()
        dest = cf.gen_unique_str("vectorless_restore")
        snap = cf.gen_unique_str("vectorless_snapshot")
        self._create(client, name, indexed=indexed, num_shards=1)
        client.load_collection(name)
        rows = [{"id": i, "score": i, "tag": "old"} for i in (1, 2, 3)]
        assert client.insert(name, rows)["insert_count"] == 3
        rows[1].update(score=None, tag="updated")
        assert client.upsert(name, rows[1:2])["upsert_count"] == 1
        assert client.delete(name, ids=[3])["delete_count"] == 1
        client.flush(name)
        assert read_rows(client, name, list(rows[0])) == rows[:2]

        def schema_fields(collection):
            return [
                (f["name"], f["type"], f.get("nullable", False), f.get("is_primary", False), f.get("params"))
                for f in client.describe_collection(collection)["fields"]
            ]

        snapshot_fields = schema_fields(name)

        def cleanup_snapshot():
            if snap in client.list_snapshots(collection_name=name, timeout=30):
                client.drop_snapshot(snap, name, timeout=30)

        request.addfinalizer(cleanup_snapshot)
        record_property("snapshot", repr((snap, rows[:2])))
        client.create_snapshot(snap, name)
        assert snap in client.list_snapshots(collection_name=name)
        info = client.describe_snapshot(snap, name)
        assert (info.name, info.collection_name) == (snap, name)
        later = {"id": 4, "score": 4, "tag": "later"}
        assert client.insert(name, [later])["insert_count"] == 1
        source = read_rows(client, name, list(later))
        record_property("snapshot_later", repr((name, snap, source)))
        assert source == rows[:2] + [later]
        self.tear_down_collection_names.append(dest)
        job = client.restore_snapshot(snap, name, dest)
        assert job > 0, job
        deadline = time.monotonic() + 180
        while (remaining := deadline - time.monotonic()) > 0:
            state = client.get_restore_snapshot_state(job, timeout=min(10, remaining))
            assert (state.job_id, state.snapshot_name) == (job, snap), state
            # Proxy resolves the destination name on a best-effort basis.
            assert state.collection_name in ("", dest), state
            if state.state == "RestoreSnapshotCompleted":
                break
            assert state.state != "RestoreSnapshotFailed", state.reason
            time.sleep(min(1, max(0, deadline - time.monotonic())))
        else:
            pytest.fail(f"Restore job {job} did not complete within 180 seconds")
        record_property("restore_job", repr((job, state.state)))
        assert client.list_indexes(dest) == (["score"] if indexed else [])
        if indexed:
            for collection in (name, dest):
                definition = client.describe_index(collection, "score")
                assert definition["field_name"] == "score"
                assert definition["index_type"] == "INVERTED"
        assert schema_fields(name) == snapshot_fields
        assert schema_fields(dest) == snapshot_fields
        for reload in (False, True):
            if reload:
                client.release_collection(dest)
            client.load_collection(dest)
            assert client.get_load_state(dest)["state"] == LoadState.Loaded
            restored = read_rows(client, dest, list(rows[0]))
            source = read_rows(client, name, list(later))
            record_property("snapshot_ledgers", repr((snap, job, reload, name, source, dest, restored)))
            assert restored == rows[:2]
            assert source == rows[:2] + [later]
            with pytest.raises(MilvusException) as exc:
                client.search(dest, data=[[1.0, 0.0]], limit=1)
            assert_no_vector_error(exc.value, dest)


class TestVectorlessScalarTypes(VectorlessTestBase):
    @pytest.mark.tags(CaseLabel.L1)
    @pytest.mark.parametrize("match", [False, True], ids=["plain", "match"])
    def test_text_payload_and_match(self, match, record_property):
        """TC-L1-14. StorageV3 TEXT preserves original payloads across reload."""
        record_property("text_sdk", pymilvus.__version__)
        check_versions()
        client = self._client()
        name = cf.gen_collection_name_by_testcase_name()
        schema = client.create_schema(auto_id=False, enable_dynamic_field=False)
        schema.add_field("id", DataType.INT64, is_primary=True)
        schema.add_field("content", DataType.TEXT, nullable=True, enable_analyzer=match, enable_match=match)
        self._create_for_test(client, name, schema=schema, num_shards=1, consistency_level="Strong")
        fields = client.describe_collection(name)["fields"]
        assert {f["name"]: DataType(f["type"]) for f in fields} == {"id": DataType.INT64, "content": DataType.TEXT}
        content = next(f for f in fields if f["name"] == "content")
        assert content["nullable"]
        for option in ("enable_match", "enable_analyzer"):
            assert str(content["params"].get(option, False)).lower() == str(match).lower(), content
        record_property("text_fields", repr(fields))
        rows = [{"id": i, "content": "ordinary"} for i in range(INDEX_ROWS + 2)]
        rows[0]["content"] = "original"
        rows[1]["content"] = ""
        rows[2]["content"] = None
        assert client.insert(name, rows)["insert_count"] == len(rows)
        client.flush(name)
        segments = self.wait_for_compaction_eligible_segments(
            client, name, 1, poll_interval=0.15, expected_rows=len(rows), timeout=180
        )
        assert all(segment.storage_version == 3 for segment in segments), segments
        record_property("storage_v3_segments", repr([seg.segment_id for seg in segments]))
        rows[0]["content"] = "long " * 4096 + "uniqueneedle"
        assert client.upsert(name, rows[:1])["upsert_count"] == 1
        client.flush(name)
        idx = client.prepare_index_params()
        existing = client.list_indexes(name)
        idx.add_index("content", index_type="INVERTED")
        with pytest.raises(MilvusException) as exc:
            client.create_index(name, idx)
        assert exc.value.code == 1100, exc.value
        record_property("text_index_rejection", repr((exc.value.code, exc.value.message)))
        assert client.list_indexes(name) == existing
        for reload in (False, True):
            if reload:
                client.release_collection(name)
            client.load_collection(name)
            assert client.get_load_state(name)["state"] == LoadState.Loaded
            record_property("text_indexes", repr(client.list_indexes(name)))
            actual = read_rows(client, name, ["id", "content"])
            record_property("text_readback", repr((reload, actual)))
            assert actual == rows
            if match:
                expr = 'TEXT_MATCH(content, "uniqueneedle")'
                hits = read_rows(client, name, ["id"], expr)
                record_property("text_match", repr((reload, expr, hits)))
                assert hits == [{"id": 0}]
        with pytest.raises(MilvusException) as comparison:
            client.query(name, filter='content == "ordinary"', output_fields=["id"])
        record_property("text_comparison_rejection", repr((comparison.value.code, comparison.value.message)))
        assert comparison.value.code == 1100, comparison.value
        assert "filter on text field (content) is not supported" in comparison.value.message.lower()
        with pytest.raises(MilvusException) as exc:
            client.search(name, data=[[1.0, 0.0]], limit=1)
        record_property("text_search_rejection", repr((exc.value.code, exc.value.message)))
        assert_no_vector_error(exc.value, name)

    @pytest.mark.tags(CaseLabel.L1)
    @pytest.mark.parametrize("vector", [False, True], ids=["scalar", "vector_control"])
    @pytest.mark.parametrize("kind", ["point", "ts", "both"])
    def test_new_scalar_types(self, vector, kind, record_property):
        """Compare GEOMETRY and TIMESTAMPTZ round trips on the same build."""
        from datetime import datetime

        client = self._client()
        name = cf.gen_collection_name_by_testcase_name()
        schema = client.create_schema(auto_id=False, enable_dynamic_field=False)
        schema.add_field("id", DataType.INT64, is_primary=True)
        kinds = {"point": DataType.GEOMETRY, "ts": DataType.TIMESTAMPTZ}
        values = {"point": "POINT (1 2)", "ts": "2025-01-02T08:00:00+08:00"}
        selected = [kind] if kind != "both" else list(kinds)
        for field in selected:
            schema.add_field(field, kinds[field], nullable=True)
        rows = [
            {"id": 1, **{field: values[field] for field in selected}},
            {"id": 2, **dict.fromkeys(selected)},
        ]
        idx = None
        if vector:
            schema.add_field("emb", DataType.FLOAT_VECTOR, dim=2)
            idx = client.prepare_index_params()
            idx.add_index("emb", index_type="FLAT", metric_type="L2")
            for row in rows:
                row["emb"] = [1.0, 0.0]
        self._create_for_test(client, name, schema=schema, index_params=idx, consistency_level="Strong")
        assert client.insert(name, rows)["insert_count"] == len(rows)
        client.flush(name)
        client.load_collection(name)
        types = {field["name"]: field["type"] for field in client.describe_collection(name)["fields"]}
        assert types == {field["name"]: field["type"] for field in schema.to_dict()["fields"]}
        actual = read_rows(client, name, ["id", *selected])
        record_property("scalar_roundtrip", repr((types, actual)))
        assert [v["id"] for v in actual] == [1, 2]
        if "point" in selected:
            assert actual[0]["point"].replace("POINT", "").strip(" ()").split() == ["1", "2"]
        if "ts" in selected:
            assert datetime.fromisoformat(actual[0]["ts"].replace("Z", "+00:00")) == datetime.fromisoformat(
                values["ts"]
            )
        assert actual[1] == {"id": 2, **dict.fromkeys(selected)}

    @pytest.mark.tags(CaseLabel.L1)
    @pytest.mark.parametrize("role", ["primary", "partition", "clustering"])
    def test_text_key_admission(self, role):
        """TC-L1-14. Unsupported TEXT key roles must leave no collection behind."""
        client = self._client()
        name = cf.gen_collection_name_by_testcase_name()
        schema = client.create_schema(auto_id=False, enable_dynamic_field=False)
        if role != "primary":
            schema.add_field("id", DataType.INT64, is_primary=True)
        key_flag = {"primary": "is_primary", "partition": "is_partition_key", "clustering": "is_clustering_key"}[role]
        self.tear_down_collection_names.append(name)
        with pytest.raises(MilvusException) as error:
            schema.add_field("content", DataType.TEXT, **{key_flag: True})
            client.create_collection(name, schema=schema)
        message = error.value.message.lower()
        assert any(token in message for token in (role, "int64", "varchar")), error.value
        assert not client.has_collection(name)


class TestVectorlessExternal(ExternalTableTestBase):
    def _refresh_job(self, client, name, *, timeout=REFRESH_TIMEOUT):
        job, progress = self.refresh_and_poll_terminal(client, name, timeout=timeout)
        assert job > 0 and (progress.job_id, progress.collection_name) == (job, name), (
            job,
            name,
            progress.job_id,
            progress.collection_name,
        )
        return job, progress

    def _admit_external(self, client, name, schema, vector, record_property):
        declared = evidence_setting("VECTORLESS_EXTERNAL_CONTRACT")
        actual = (
            client.get_server_version(),
            client.get_server_version(detail=True)["git_commit"],
            pymilvus.__version__,
        )
        record_property("external_versions", repr(actual))
        if declared is not None:
            contract = json.loads(declared)
            assert actual == (contract["server"], contract["commit"], contract["sdk"])
            assert contract["reference"] and type(contract["scalar"]) is bool
            record_property("external_contract", repr((actual, contract["reference"], contract["scalar"])))
            if not vector and not contract["scalar"]:
                assert contract["message"] and int(contract["code"]) > 0
                with pytest.raises(MilvusException) as denied:
                    client.create_collection(name, schema=schema)
                record_property("external_schema_denial", repr((denied.value.code, denied.value.message)))
                assert denied.value.code == int(contract["code"]) and contract["message"] in denied.value.message
                assert not client.has_collection(name)
                return False
            assert contract["primary"] == "__virtual_pk__" and contract["refresh"] and contract["load"]
            assert contract["vector_index"] == "AUTOINDEX"
        self.create_collection(client, name, schema=schema, force_teardown=False)
        fields = client.describe_collection(name)["fields"]
        [primary] = [field for field in fields if field.get("is_primary")]
        assert primary["name"] == "__virtual_pk__" and primary["auto_id"] and primary["type"] == DataType.INT64
        return True

    @pytest.mark.tags(CaseLabel.L1)
    @pytest.mark.parametrize("vector", [False, True], ids=["scalar", "vector_control"])
    def test_refresh_readback(self, minio_env, vector, record_property, request):
        client = self._client()
        name = cf.gen_collection_name_by_testcase_name()
        storage, config = minio_env
        prefix = f"external-e2e-vectorless/{name}"

        def cleanup():
            if client.has_collection(name, timeout=30):
                client.drop_collection(name, timeout=30)
            assert not client.has_collection(name, timeout=30), name

        request.addfinalizer(lambda: cleanup_minio_prefix(storage, config["bucket"], f"{prefix}/"))
        request.addfinalizer(cleanup)
        schema = client.create_schema(
            external_source=build_external_source(config, prefix), external_spec=build_external_spec(config)
        )
        for field, dtype, options in [
            ("id", DataType.INT64, {}),
            ("score", DataType.INT32, {}),
            ("tag", DataType.VARCHAR, {"max_length": 32}),
        ]:
            schema.add_field(field, dtype, external_field=field, **options)
        schema.add_field("body", DataType.TEXT, external_field="body", nullable=True)
        if vector:
            schema.add_field("emb", DataType.FLOAT_VECTOR, external_field="emb", dim=2)
        if not self._admit_external(client, name, schema, vector, record_property):
            return
        fields = client.describe_collection(name)["fields"]
        record_property("external_fields", repr(fields))
        assert [DataType(f["type"]) for f in fields if f["name"] == "body"] == [DataType.TEXT]
        assert any(DataType(f["type"]) == DataType.FLOAT_VECTOR for f in fields) == vector

        def upload_part(version, ids):
            cols = {
                "id": pa.array(ids, type=pa.int64()),
                "score": pa.array([100 + i for i in ids], type=pa.int32()),
                "body": [f"external row {i}" for i in ids],
                "tag": [f"r{i}" for i in ids],
            }
            if vector:
                cols["emb"] = pa.array([[float(i), 1.0] for i in ids], type=pa.list_(pa.float32(), 2))
            buf = pa.BufferOutputStream()
            pq.write_table(pa.table(cols), buf)
            upload_parquet(
                storage,
                config["bucket"],
                f"{prefix}/part{version}.parquet",
                buf.getvalue().to_pybytes(),
            )

        def check_rows(ids):
            state = client.get_load_state(name)
            record_property("refresh_state", repr((name, ids, state)))
            assert state["state"] == LoadState.Loaded
            mapping = {}
            expected = [{"id": i, "score": 100 + i, "tag": f"r{i}", "body": f"external row {i}"} for i in ids]
            assert client.query(name, filter="", output_fields=["count(*)"], consistency_level="Strong") == [
                {"count(*)": len(expected)}
            ]
            for expr, truth in [("id >= 1", expected), ("score == 102", expected[1:2])]:
                rows = client.query(
                    name,
                    filter=expr,
                    output_fields=["id", "score", "tag", "body", "__virtual_pk__"],
                    consistency_level="Strong",
                )
                record_property("refresh_query", repr((name, ids, expr, rows)))
                assert len({row["__virtual_pk__"] for row in rows}) == len(truth)
                for row in rows:
                    pk = row["__virtual_pk__"]
                    assert pk is not None
                    assert mapping.setdefault(row["id"], pk) == pk
                record_property(f"virtual_pk_{len(ids)}", repr(mapping))
                projected = [{k: row[k] for k in ("id", "score", "tag", "body")} for row in rows]
                assert sorted(projected, key=lambda r: r["id"]) == truth
            if vector:
                hits = client.search(
                    name,
                    data=[[float(i), 1.0] for i in ids],
                    anns_field="emb",
                    output_fields=["id", "score"],
                    limit=1,
                    consistency_level="Strong",
                )
                assert len(hits) == len(ids), hits
                for row, group in zip(expected, hits, strict=True):
                    [hit] = group
                    assert hit["__virtual_pk__"] == mapping[row["id"]], hit
                    assert hit["distance"] == pytest.approx(0.0), hit
                    assert (hit["entity"]["id"], hit["entity"]["score"]) == (row["id"], row["score"]), hit
            return mapping

        # Step 1: Refresh the initial file and load the collection.
        upload_part(0, [1, 2])
        initial_job, progress = self._refresh_job(client, name)
        record_property("refresh_job_0", str(initial_job))
        assert progress.state == "RefreshCompleted", progress.reason
        if vector:
            self.add_vector_index(client, name, "emb")
        client.load_collection(name)
        check_rows([1, 2])

        # Step 2: Append a file and verify both old and new rows after refresh.
        upload_part(1, [3])
        append_job, progress = self._refresh_job(client, name)
        record_property("refresh_job_1", str(append_job))
        assert append_job != initial_job, append_job
        assert progress.state == "RefreshCompleted", progress.reason
        refreshed_ids = [1, 2, 3]
        refreshed_keys = check_rows(refreshed_ids)
        assert client.get_load_state(name)["state"] == LoadState.Loaded

        # Step 3: Verify the scalar external collection rejects unsupported operations.
        if not vector:
            row = {"id": 4, "score": 104, "tag": "r4"}
            for operation, write, kwargs in (
                ("insert", client.insert, {"data": [row]}),
                ("upsert", client.upsert, {"data": [dict(row, __virtual_pk__=0)]}),
                ("delete", client.delete, {"filter": "id == 1"}),
            ):
                with pytest.raises(MilvusException) as exc:
                    write(name, **kwargs)
                record_property("external_read_only", repr((operation, exc.value.code, exc.value.message)))
                assert exc.value.code == 1100, exc.value
                expected = f"{operation} operation is not supported for external collection {name}"
                assert expected in exc.value.message, exc.value
                assert check_rows(refreshed_ids) == refreshed_keys, operation
            with pytest.raises(MilvusException) as exc:
                client.search(name, data=[[1.0, 0.0]], limit=1)
            assert exc.value.code == 1100, exc.value
            record_property("external_search_rejection", repr((exc.value.code, exc.value.message)))
            assert f"collection {name} has no vector field, search is not supported" in exc.value.message
            assert check_rows(refreshed_ids) == refreshed_keys

    @pytest.mark.tags(CaseLabel.L1)
    @pytest.mark.parametrize("vector", [False, True], ids=["scalar", "vector"])
    @pytest.mark.parametrize("layout", ["flat", "nested_parent", "mixed_parent", "explicit_child"])
    def test_directory_discovery(self, minio_env, vector, layout, request, record_property):
        """Refresh only files immediately below the configured source directory."""
        storage, config = minio_env
        client = self._client()
        name = cf.gen_collection_name_by_testcase_name()
        prefix = f"external-e2e-vectorless/{name}/"
        request.addfinalizer(lambda: cleanup_minio_prefix(storage, config["bucket"], prefix))
        source = prefix + "child/" if layout == "explicit_child" else prefix
        schema = client.create_schema(
            external_source=build_external_source(config, source.rstrip("/")), external_spec=build_external_spec(config)
        )
        schema.add_field("id", DataType.INT64, external_field="id")
        if vector:
            schema.add_field("emb", DataType.FLOAT_VECTOR, external_field="emb", dim=2)
        request.addfinalizer(lambda: client.drop_collection(name) if client.has_collection(name) else None)
        if not self._admit_external(client, name, schema, vector, record_property):
            return
        paths = {
            "flat": ["one", "two"],
            "nested_parent": ["child/one"],
            "mixed_parent": ["one", "child/two"],
            "explicit_child": ["child/one", "child/deeper/two"],
        }[layout]
        for key, path in enumerate(paths, start=1):
            columns = {"id": pa.array([key], type=pa.int64())}
            if vector:
                columns["emb"] = pa.array([[float(key), 1.0]], type=pa.list_(pa.float32(), 2))
            buffer = pa.BufferOutputStream()
            pq.write_table(pa.table(columns), buffer)
            upload_parquet(storage, config["bucket"], prefix + path + ".parquet", buffer.getvalue().to_pybytes())
        job, progress = self._refresh_job(client, name, timeout=60)
        record_property("directory_refresh", repr((job, source, paths, progress.state, progress.reason)))
        if layout == "nested_parent":
            assert progress.state == "RefreshFailed" and "no files found" in progress.reason.lower(), job
            return
        assert progress.state == "RefreshCompleted", (job, progress.reason)
        if vector:
            self.add_vector_index(client, name, "emb")
        client.load_collection(name)
        expected = [1, 2] if layout == "flat" else [1]
        rows = client.query(name, filter="id >= 0", output_fields=["id"], consistency_level="Strong")
        record_property("directory_rows", repr(rows))
        assert sorted(row["id"] for row in rows) == expected


class TestVectorlessFieldContracts(VectorlessTestBase):
    """Use independent schemas for mutations and admission checks."""

    @pytest.fixture
    def client(self):
        return self._client()

    @pytest.fixture
    def name(self):
        name = cf.gen_collection_name_by_testcase_name()
        self.tear_down_collection_names.append(name)
        return name

    @staticmethod
    def _create_scalar(client, name, *, score_type=DataType.INT64):
        schema = client.create_schema(auto_id=False, enable_dynamic_field=False)
        schema.add_field("id", DataType.INT64, is_primary=True)
        schema.add_field("score", score_type)
        client.create_collection(name, schema=schema, consistency_level="Strong")

    @pytest.mark.tags(CaseLabel.L1)
    @pytest.mark.parametrize(
        "vector,scalar", [(False, True), (True, True), (True, False)], ids=["scalar", "mixed", "vector_only"]
    )
    def test_struct_schema_search_classification(self, client, name, vector, scalar):
        """F07. Only a typed vector child should enable vector search."""
        schema = client.create_schema(auto_id=False, enable_dynamic_field=False)
        schema.add_field("id", DataType.INT64, is_primary=True)
        child = client.create_struct_field_schema()
        if scalar:
            child.add_field("value", DataType.INT64)
        if vector:
            child.add_field("emb", DataType.FLOAT_VECTOR, dim=4)
        schema.add_field("items", DataType.ARRAY, element_type=DataType.STRUCT, struct_schema=child, max_capacity=8)
        client.create_collection(name, schema=schema, consistency_level="Strong")
        fields = {f["name"]: f for f in client.describe_collection(name)["fields"]}
        assert set(fields) == {"id", "items"}
        assert fields["items"]["type"] == DataType.ARRAY and fields["items"]["element_type"] == DataType.STRUCT
        children = {f["name"]: f["type"] for f in fields["items"]["struct_fields"]}
        expected = {"value": DataType.INT64} if scalar else {}
        rows = [{"id": i, "items": [{"value": 10 * i} if scalar else {}]} for i in (1, 2)]
        probe = [1.0, 0.0, 0.0, 0.0]
        if vector:
            expected["emb"] = DataType.FLOAT_VECTOR
            rows[0]["items"][0]["emb"] = probe
            rows[1]["items"][0]["emb"] = [0.0, 1.0, 0.0, 0.0]
            with pytest.raises(MilvusException) as missing:
                client.load_collection(name)
            assert missing.value.code == 700 and "index not found" in missing.value.message, missing.value
            assert client.get_load_state(name)["state"] == LoadState.NotLoad
            idx = client.prepare_index_params()
            idx.add_index("items[emb]", index_type="FLAT", metric_type="L2")
            client.create_index(name, idx)
        assert children == expected
        assert client.insert(name, rows)["insert_count"] == len(rows)
        client.flush(name)
        for reload in (False, True):
            if reload:
                client.release_collection(name)
            client.load_collection(name)
            assert client.get_load_state(name)["state"] == LoadState.Loaded
            assert read_rows(client, name, ["id", "items"]) == rows
            if vector:
                hits = client.search(
                    name,
                    data=[probe],
                    anns_field="items[emb]",
                    limit=1,
                    search_params={"metric_type": "L2", "params": {}},
                )
                assert len(hits) == 1, hits
                assert [hit["id"] for hit in hits[0]] == [1]
            else:
                with pytest.raises(MilvusException) as error:
                    client.search(name, data=[probe], limit=1)
                assert_no_vector_error(error.value, name)

    @pytest.mark.tags(CaseLabel.L1)
    @pytest.mark.parametrize("drop_child", [False, True], ids=["whole_struct", "last_vector_child"])
    def test_struct_online_vector_removal(self, client, name, drop_child):
        """F07. Removing the last nested vector returns the same loaded collection to scalar-only."""
        self._create_scalar(client, name)
        client.insert(name, [{"id": 1, "score": 7}])
        client.flush(name)
        client.load_collection(name)
        identity = client.describe_collection(name)["collection_id"]
        child = client.create_struct_field_schema()
        child.add_field("value", DataType.INT64)
        child.add_field("emb", DataType.FLOAT_VECTOR, dim=4)
        client.add_collection_struct_field(name, "items", child, 8, nullable=True)
        assert read_rows(client, name, ["id", "score"]) == [{"id": 1, "score": 7}]
        for field in ["items[emb]", "items"] if drop_child else ["items"]:
            client.drop_collection_field(name, field_name=field)
            desc = client.describe_collection(name)
            assert desc["collection_id"] == identity
            fields = {f["name"]: f for f in desc["fields"]}
            if field == "items[emb]":
                assert [f["name"] for f in fields["items"]["struct_fields"]] == ["value"]
            else:
                assert set(fields) == {"id", "score"}
            assert client.get_load_state(name)["state"] == LoadState.Loaded
            with pytest.raises(MilvusException) as exc:
                client.search(name, data=[[1.0, 0.0, 0.0, 0.0]], limit=1)
            assert_no_vector_error(exc.value, name)
            assert read_rows(client, name, ["id", "score"]) == [{"id": 1, "score": 7}]
        client.release_collection(name)
        client.load_collection(name)
        assert read_rows(client, name, ["id", "score"]) == [{"id": 1, "score": 7}]

    @pytest.mark.tags(CaseLabel.L1)
    @pytest.mark.parametrize(
        "kind,options",
        [
            (DataType.FLOAT_VECTOR, {}),
            (DataType.FLOAT_VECTOR, {"dim": 1}),
            (DataType.BINARY_VECTOR, {"dim": 7}),
            (DataType.SPARSE_FLOAT_VECTOR, {"dim": 8}),
        ],
    )
    def test_invalid_vector_atomicity(self, client, name, kind, options):
        self._create_scalar(client, name)
        rows = [{"id": 1, "score": 42}]
        assert client.insert(name, rows)["insert_count"] == 1
        before = client.describe_collection(name)
        reason = {
            (DataType.FLOAT_VECTOR, None): "vector field must have dimension specified",
            (DataType.FLOAT_VECTOR, 1): "invalid dimension: 1.",
            (DataType.BINARY_VECTOR, 7): "binary vector dimension should be multiple of 8",
            (DataType.SPARSE_FLOAT_VECTOR, 8): "dim should not be specified for sparse vector field",
        }[kind, options.get("dim")]
        with pytest.raises(MilvusException) as refusal:
            client.add_collection_field(name, field_name="bad", data_type=kind, nullable=True, **options)
        assert refusal.value.code == 1100 and reason in refusal.value.message, refusal.value
        after = client.describe_collection(name)
        assert after["fields"] == before["fields"]
        assert after["collection_id"] == before["collection_id"]
        assert client.get_load_state(name)["state"] == LoadState.NotLoad
        client.load_collection(name)
        assert read_rows(client, name, ["id", "score"]) == rows
        client.release_collection(name)

        client.add_collection_field(name, field_name="valid", data_type=DataType.FLOAT_VECTOR, nullable=True, dim=4)
        recovered = client.describe_collection(name)
        assert recovered["collection_id"] == before["collection_id"]
        assert sorted(f["name"] for f in recovered["fields"]) == ["id", "score", "valid"]
        field = next(f for f in recovered["fields"] if f["name"] == "valid")
        assert field["type"] == DataType.FLOAT_VECTOR and field["nullable"] and int(field["params"]["dim"]) == 4, field

    @pytest.mark.tags(CaseLabel.L1)
    @pytest.mark.parametrize("populated", [False, True])
    @pytest.mark.parametrize("nullable", ["omitted", False, True])
    def test_nullable_admission(self, client, name, populated, nullable, monkeypatch, record_property):
        record_property("admission_sdk", pymilvus.__version__)
        check_versions()
        self._create_scalar(client, name)
        if populated:
            client.insert(name, [{"id": 1, "score": 42}])
        client.load_collection(name)
        stub = client._get_connection()._stub
        requests = []

        def capture(rpc):
            def call(request, *args, **kwargs):
                requests.append(request)
                return rpc(request, *args, **kwargs)

            return call

        for method in ("AlterCollectionSchema", "AddCollectionField"):
            monkeypatch.setattr(stub, method, capture(getattr(stub, method)))
        options = {} if nullable == "omitted" else {"nullable": nullable}
        if nullable is True:
            client.add_collection_field(name, field_name="emb", data_type=DataType.FLOAT_VECTOR, dim=4, **options)
            assert next(f for f in client.describe_collection(name)["fields"] if f["name"] == "emb")["nullable"]
            assert requests and all(request.collection_name == name for request in requests)
            assert client.get_load_state(name)["state"] == LoadState.Loaded
            assert read_rows(client, name, ["id", "score", "emb"]) == (
                [{"id": 1, "score": 42, "emb": None}] if populated else []
            )
        else:
            before = client.describe_collection(name)["fields"]
            with pytest.raises(ParamError) as error:
                client.add_collection_field(name, field_name="emb", data_type=DataType.FLOAT_VECTOR, dim=4, **options)
            assert error.value.code == 1
            assert error.value.message == "Adding vector field to existing collection requires nullable=True"
            assert requests == []
            assert client.describe_collection(name)["fields"] == before
            assert read_rows(client, name, ["id", "score"]) == ([{"id": 1, "score": 42}] if populated else [])

    @pytest.mark.tags(CaseLabel.L1)
    @pytest.mark.parametrize(
        "kind,options",
        [
            (DataType.FLOAT_VECTOR, {"dim": 4}),
            (DataType.BINARY_VECTOR, {"dim": 8}),
            (DataType.SPARSE_FLOAT_VECTOR, {}),
        ],
    )
    def test_first_vector_types(self, client, name, kind, options):
        self._create_scalar(client, name)
        client.load_collection(name)
        client.insert(name, [{"id": 1, "score": 42}])
        cid = client.describe_collection(name)["collection_id"]
        client.add_collection_field(name, field_name="emb", data_type=kind, nullable=True, **options)
        desc = client.describe_collection(name)
        field = next(f for f in desc["fields"] if f["name"] == "emb")
        assert field["type"] == kind and field["nullable"]
        for key, value in options.items():
            assert int(field["params"][key]) == value
        assert desc["collection_id"] == cid
        assert client.get_load_state(name)["state"].name == "Loaded"
        rows = list(client.get(name, ids=[1], output_fields=["id", "score", "emb"], consistency_level="Strong"))
        assert rows == [{"id": 1, "score": 42, "emb": None}]

    @pytest.mark.tags(CaseLabel.L1)
    def test_duplicate_name_preserves_scalar(self, client, name):
        self._create_scalar(client, name)
        client.load_collection(name)
        client.insert(name, [{"id": 1, "score": 42}])
        before = client.describe_collection(name)
        with pytest.raises(MilvusException) as refusal:
            client.add_collection_field(name, field_name="score", data_type=DataType.FLOAT_VECTOR, dim=4, nullable=True)
        assert refusal.value.code == 1100 and "duplicated field name score" in refusal.value.message, refusal.value
        after = client.describe_collection(name)
        assert after["collection_id"] == before["collection_id"]
        assert after["fields"] == before["fields"]
        assert client.get_load_state(name)["state"] == LoadState.Loaded
        assert list(client.get(name, ids=[1], output_fields=["id", "score"], consistency_level="Strong")) == [
            {"id": 1, "score": 42}
        ]

    @pytest.mark.tags(CaseLabel.L1)
    @pytest.mark.parametrize("released", [False, True])
    @pytest.mark.parametrize("scalar_index", [False, True])
    def test_two_vectors_drop(self, client, name, released, scalar_index, record_property, monkeypatch):
        """Retain the actual Search status and per-key ledger through both online and released drops."""
        stub = client._get_connection()._stub
        search_rpc = stub.Search

        def capture_search(request, *args, **kwargs):
            response = search_rpc(request, *args, **kwargs)
            if request.collection_name == name:
                record_property(
                    "drop_search_status", repr((time.time_ns(), response.status.code, response.status.reason))
                )
            return response

        monkeypatch.setattr(stub, "Search", capture_search)
        self._create_scalar(client, name)
        for field in ("a", "b"):
            client.add_collection_field(name, field_name=field, data_type=DataType.FLOAT_VECTOR, dim=4, nullable=True)
        idx = client.prepare_index_params()
        for field in ("a", "b"):
            idx.add_index(field, index_type="FLAT", metric_type="L2")
        if scalar_index:
            idx.add_index("score", index_name="score_idx", index_type="INVERTED")
        client.create_index(name, idx)
        # Reverse the vector order so the same probe identifies a different row in each field.
        expected = {pk: 41 + pk for pk in range(100)}
        response = client.insert(
            name,
            [
                {"id": pk, "score": score, "a": [float(pk), 0.0, 0.0, 0.0], "b": [float(99 - pk), 0.0, 0.0, 0.0]}
                for pk, score in expected.items()
            ],
        )
        assert response["insert_count"] == len(expected)
        client.flush(name)
        client.load_collection(name)
        old_id = next(f["field_id"] for f in client.describe_collection(name)["fields"] if f["name"] == "b")
        scalar_indexes = {"score_idx"} if scalar_index else set()

        def ledger(stage):
            rows = client.query(
                name, filter="id >= 0", limit=101, output_fields=["id", "score"], consistency_level="Strong"
            )
            actual = {row["id"]: row["score"] for row in rows}
            delta = {
                pk: (expected.get(pk), actual.get(pk))
                for pk in expected.keys() | actual.keys()
                if expected.get(pk) != actual.get(pk)
            }
            snapshot = (stage, client.describe_collection(name), client.list_indexes(name), client.get_load_state(name))
            record_property("drop_ledger", repr((snapshot, len(rows), actual, delta)))
            assert snapshot[3]["state"] == LoadState.Loaded
            vectors = {f["name"] for f in snapshot[1]["fields"] if f["name"] in {"a", "b"}}
            assert set(snapshot[2]) == scalar_indexes | vectors
            assert len(rows) == len(expected) and actual == expected, stage

        ledger("baseline")
        for field, expected_id in (("a", 7), ("b", 92)):
            spec = client.describe_index(name, field)
            assert spec["field_name"] == field and spec["state"] == "Finished"
            assert spec["index_type"] == "FLAT" and spec["metric_type"] == "L2"
            hits = client.search(
                name,
                data=[[7.0, 0.0, 0.0, 0.0]],
                anns_field=field,
                filter="id in [7, 92]",
                limit=1,
                consistency_level="Strong",
            )
            assert len(hits) == 1, hits
            assert [hit["id"] for hit in hits[0]] == [expected_id], field
            assert hits[0][0]["distance"] == pytest.approx(0.0)
        for field, remaining in (("a", {"b"}), ("b", set())):
            if released:
                client.release_collection(name)
            client.drop_collection_field(name, field_name=field)
            state = client.get_load_state(name)["state"]
            description = client.describe_collection(name)
            fields = {f["name"] for f in description["fields"]}
            indexes = set(client.list_indexes(name))
            record_property("drop_state", repr((field, description, state, indexes)))
            assert state == (LoadState.NotLoad if released else LoadState.Loaded)
            assert fields == {"id", "score"} | remaining
            assert indexes == scalar_indexes | remaining

            if released:
                client.load_collection(name)
            ledger("after drop " + field)
            if remaining:
                hits = client.search(
                    name, data=[[1.0, 0.0, 0.0, 0.0]], anns_field="b", limit=1, consistency_level="Strong"
                )
                record_property("remaining_vector_search", repr((field, hits)))
                assert len(hits) == 1, hits
                assert [hit["id"] for hit in hits[0]] == [98]
                assert hits[0][0]["distance"] == pytest.approx(0.0)
            else:
                with pytest.raises(MilvusException) as exc:
                    client.search(name, data=[[1.0, 0.0, 0.0, 0.0]], limit=1)
                record_property("last_vector_search", repr((field, exc.value.code, exc.value.message)))
                assert exc.value.code == 1100 and "has no vector field" in exc.value.message

        expected[1] = 1001
        assert client.upsert(name, [{"id": 1, "score": expected[1]}])["upsert_count"] == 1
        ledger("after upsert before reload")
        client.release_collection(name)
        client.load_collection(name)
        ledger("after reload")
        client.add_collection_field(name, field_name="b", data_type=DataType.FLOAT_VECTOR, dim=8, nullable=True)
        new = next(f for f in client.describe_collection(name)["fields"] if f["name"] == "b")
        assert new["field_id"] != old_id and int(new["params"]["dim"]) == 8
        rows = client.query(name, filter="id >= 0", limit=101, output_fields=["id", "b"], consistency_level="Strong")
        assert len(rows) == 100 and {row["id"]: row["b"] for row in rows} == dict.fromkeys(expected)
        assert set(client.list_indexes(name)) == scalar_indexes
        client.drop_collection_field(name, field_name="b")
        assert {f["name"] for f in client.describe_collection(name)["fields"]} == {"id", "score"}
        assert set(client.list_indexes(name)) == scalar_indexes
        assert client.get_load_state(name)["state"] == LoadState.Loaded
        with pytest.raises(MilvusException) as rejected:
            client.search(name, data=[[0.0] * 8], limit=1)
        record_property("unindexed_search", repr((rejected.value.code, rejected.value.message)))
        assert_no_vector_error(rejected.value, name)
        ledger("unindexed round trip")

    @pytest.mark.tags(CaseLabel.L1)
    @pytest.mark.parametrize("indexes,inline", [(0, False), (1, False), (1, True), (2, False), (2, True)])
    def test_scalar_index_and_partition_load(self, client, name, indexes, inline, record_property):
        """Compare creation-time and deferred indexes on identical partition and full-table reads."""
        schema = client.create_schema(auto_id=False, enable_dynamic_field=False)
        schema.add_field("id", DataType.INT64, is_primary=True)
        schema.add_field("score", DataType.INT64)
        idx = client.prepare_index_params()
        if indexes:
            idx.add_index("score", index_type="INVERTED", index_name="score_idx")
        if indexes == 2:
            idx.add_index("id", index_type="INVERTED", index_name="id_idx")
        options = {"index_params": idx} if inline else {}
        client.create_collection(name, schema=schema, consistency_level="Strong", **options)
        state = client.get_load_state(name)
        record_property("creation_load_state", repr((indexes, inline, state)))
        assert state["state"] == (LoadState.Loaded if inline else LoadState.NotLoad), state
        if inline:
            client.release_collection(name)
        client.create_partition(name, "p")
        client.create_partition(name, "q")
        rows = [{"id": i, "score": i + 41} for i in range(INDEX_ROWS)]
        # Both partitions match the same predicate, so ignoring partition_names changes the result.
        control = {"id": len(rows), "score": 42}
        assert client.insert(name, rows, partition_name="p")["insert_count"] == len(rows)
        assert client.insert(name, [control], partition_name="q")["insert_count"] == 1
        client.flush(name)
        if indexes and not inline:
            client.create_index(name, idx)
        expected_indexes = ("score_idx", "id_idx")[:indexes]
        assert sorted(client.list_indexes(name)) == sorted(expected_indexes)
        for index in expected_indexes:
            assert self.wait_for_index_ready(client, name, index, timeout=180)
            info = client.describe_index(name, index)
            assert info["field_name"] == index.removesuffix("_idx"), info
            assert info["state"] == "Finished" and info["index_type"] == "INVERTED", info
            record_property("loaded_scalar_index", repr(info))
        client.load_collection(name)
        assert client.get_load_state(name)["state"] == LoadState.Loaded
        assert read_rows(client, name, ["id", "score"]) == rows + [control]

        def matching_rows(partition):
            return client.query(
                name,
                filter="score == 42",
                partition_names=[partition],
                output_fields=["id", "score"],
                consistency_level="Strong",
            )

        assert matching_rows("p") == [{"id": 1, "score": 42}]
        assert matching_rows("q") == [control]
        client.release_collection(name)
        client.load_partitions(name, partition_names=["p"])
        assert client.get_load_state(name, partition_name="p")["state"] == LoadState.Loaded
        assert client.get_load_state(name, partition_name="q")["state"] == LoadState.NotLoad
        assert matching_rows("p") == [{"id": 1, "score": 42}]
        # A point predicate cannot detect missing rows elsewhere in the loaded partition.
        loaded = client.query(
            name,
            filter="id >= 0",
            partition_names=["p"],
            output_fields=["id", "score"],
            consistency_level="Strong",
        )
        assert sorted(loaded, key=lambda row: row["id"]) == rows
        client.release_partitions(name, partition_names=["p"])
        assert client.get_load_state(name, partition_name="p")["state"] == LoadState.NotLoad

    @pytest.mark.tags(CaseLabel.L1)
    @pytest.mark.parametrize("primary", [DataType.INT64, DataType.VARCHAR])
    @pytest.mark.parametrize("auto_id", [False, True])
    def test_primary_autoid_default_dynamic(self, client, name, primary, auto_id):
        schema = client.create_schema(auto_id=auto_id, enable_dynamic_field=True)
        schema.add_field("id", primary, is_primary=True, **({"max_length": 64} if primary == DataType.VARCHAR else {}))
        schema.add_field("score", DataType.INT64, nullable=True)
        schema.add_field("tag", DataType.VARCHAR, max_length=32, default_value="fallback")
        schema.add_field("payload", DataType.JSON, nullable=True)
        client.create_collection(name, schema=schema, consistency_level="Strong")
        row = {"unknown": {"k": 1}, "payload": {"a": None, "b": []}}
        expected_pk = "pk" if primary == DataType.VARCHAR else 7
        if not auto_id:
            row["id"] = expected_pk
        result = client.insert(name, [row])
        assert result["insert_count"] == 1, result
        [pk] = result["ids"]
        assert type(pk) is type(expected_pk), result
        if not auto_id:
            assert pk == expected_pk, result
        client.load_collection(name)
        rows = list(
            client.get(
                name, ids=[pk], output_fields=["id", "score", "tag", "payload", "unknown"], consistency_level="Strong"
            )
        )
        assert rows == [
            {"id": pk, "score": None, "tag": "fallback", "payload": {"a": None, "b": []}, "unknown": {"k": 1}}
        ]
        before = client.describe_collection(name)["fields"]
        with pytest.raises(MilvusException) as refusal:
            client.drop_collection_field(name, field_name="id")
        assert refusal.value.code == 1100 and "cannot drop primary key field" in refusal.value.message
        assert client.describe_collection(name)["fields"] == before
        assert client.get_load_state(name)["state"] == LoadState.Loaded
        assert (
            list(
                client.get(
                    name,
                    ids=[pk],
                    output_fields=["id", "score", "tag", "payload", "unknown"],
                    consistency_level="Strong",
                )
            )
            == rows
        )

    @pytest.mark.tags(CaseLabel.L1)
    def test_primary_only_scalar_evolution(self, client, name):
        """
        target: F04 primary-only collection and online scalar field evolution
        method: 1. Load two keys. 2. Add a nullable column and write it. 3. Drop it and reload.
        expected: the original keys survive, historical values start NULL and the dropped field disappears
        """
        schema = client.create_schema(auto_id=False, enable_dynamic_field=False)
        schema.add_field("id", DataType.INT64, is_primary=True)
        client.create_collection(name, schema=schema, consistency_level="Strong")
        identity = client.describe_collection(name)["collection_id"]
        rows = [{"id": 1}, {"id": 2}]
        client.insert(name, rows)
        client.flush(name)
        client.load_collection(name)
        assert read_rows(client, name, ["id"]) == rows
        client.add_collection_field(name, field_name="score", data_type=DataType.INT64, nullable=True)
        assert client.get_load_state(name)["state"] == LoadState.Loaded
        assert read_rows(client, name, ["id", "score"]) == [dict(row, score=None) for row in rows]
        client.upsert(name, [{"id": 2, "score": 42}])
        assert read_rows(client, name, ["id", "score"]) == [{"id": 1, "score": None}, {"id": 2, "score": 42}]
        client.drop_collection_field(name, field_name="score")
        for reload in (False, True):
            if reload:
                client.release_collection(name)
                client.load_collection(name)
            description = client.describe_collection(name)
            assert description["collection_id"] == identity
            assert [field["name"] for field in description["fields"]] == ["id"]
            assert client.get_load_state(name)["state"] == LoadState.Loaded
            assert read_rows(client, name, ["id"]) == rows

    @pytest.mark.tags(CaseLabel.L1)
    def test_load_without_primary_rejected(self, client, name):
        self._create_scalar(client, name)
        client.insert(name, [{"id": 1, "score": 42}])
        with pytest.raises(MilvusException) as refusal:
            client.load_collection(name, load_fields=["score"])
        assert refusal.value.code == 1100 and "does not contain primary key field" in refusal.value.message
        assert client.get_load_state(name)["state"] == LoadState.NotLoad
        client.load_collection(name)
        assert list(client.get(name, ids=[1], output_fields=["id", "score"], consistency_level="Strong")) == [
            {"id": 1, "score": 42}
        ]

    @pytest.mark.tags(CaseLabel.L1)
    @pytest.mark.parametrize("loaded", [False, True])
    def test_hybrid_and_historical_upsert(self, client, name, loaded):
        self._create_scalar(client, name)
        assert client.insert(name, [{"id": 1, "score": 42}])["insert_count"] == 1
        client.flush(name)
        if loaded:
            client.load_collection(name)
        assert client.get_load_state(name)["state"] == (LoadState.Loaded if loaded else LoadState.NotLoad)
        for field in ("a", "b"):
            client.add_collection_field(name, field_name=field, data_type=DataType.FLOAT_VECTOR, dim=4, nullable=True)
        idx = client.prepare_index_params()
        for field in ("a", "b"):
            idx.add_index(field, index_type="FLAT", metric_type="L2")
        client.create_index(name, idx)
        client.load_collection(name)
        assert list(client.get(name, ids=[1], output_fields=["id", "a", "b"], consistency_level="Strong")) == [
            {"id": 1, "a": None, "b": None}
        ]
        update = {"id": 1, "score": 42, "a": [1.0, 0.0, 0.0, 0.0], "b": [1.0, 0.0, 0.0, 0.0]}
        assert client.upsert(name, [update])["upsert_count"] == 1
        # Only the upserted row appears in both top-two lists. Either field alone ranks a different row first.
        near = [0.0, 0.0, 0.0, 0.0]
        far = [3.0, 0.0, 0.0, 0.0]
        controls = [
            {"id": 2, "score": 43, "a": near, "b": far},
            {"id": 3, "score": 44, "a": far, "b": near},
        ]
        assert client.insert(name, controls)["insert_count"] == len(controls)
        requests = [
            AnnSearchRequest(data=[near], anns_field=field, param={"metric_type": "L2", "params": {}}, limit=2)
            for field in ("a", "b")
        ]
        hits = client.hybrid_search(name, reqs=requests, ranker=RRFRanker(), limit=1, consistency_level="Strong")
        assert len(hits) == 1, hits
        assert [hit["id"] for hit in hits[0]] == [1]
        assert list(client.get(name, ids=[1], output_fields=["id", "score"], consistency_level="Strong")) == [
            {"id": 1, "score": 42}
        ]
        missing = AnnSearchRequest([[1.0, 0.0, 0.0, 0.0]], "missing_emb", {"metric_type": "L2", "params": {}}, 1)
        with pytest.raises(MilvusException) as exc:
            client.hybrid_search(
                name, reqs=[requests[0], missing], ranker=RRFRanker(), limit=1, consistency_level="Strong"
            )
        assert "missing_emb" in exc.value.message, exc.value
        after = client.hybrid_search(name, reqs=requests, ranker=RRFRanker(), limit=1, consistency_level="Strong")
        assert len(after) == 1 and [hit["id"] for hit in after[0]] == [1]

    @pytest.mark.tags(CaseLabel.L1)
    @pytest.mark.parametrize(
        "kind,options,vector,index,metric",
        [
            (DataType.BINARY_VECTOR, {"dim": 8}, bytes([1]), "BIN_FLAT", "HAMMING"),
            (DataType.SPARSE_FLOAT_VECTOR, {}, {1: 1.0, 3: 0.5}, "SPARSE_INVERTED_INDEX", "IP"),
        ],
    )
    def test_first_vector_write_search(self, client, name, kind, options, vector, index, metric):
        self._create_scalar(client, name)
        client.load_collection(name)
        client.insert(name, [{"id": 1, "score": 42}])
        client.add_collection_field(name, field_name="emb", data_type=kind, nullable=True, **options)
        idx = client.prepare_index_params()
        idx.add_index("emb", index_type=index, metric_type=metric)
        client.create_index(name, idx)
        client.insert(name, [{"id": 2, "score": 43, "emb": vector}])
        client.flush(name)
        client.load_collection(name)
        # A single non-null row always wins, even if the metric is wrong.
        if kind == DataType.BINARY_VECTOR:
            probes = [(vector, 0), (bytes([3]), 1)]
        else:
            probes = [(vector, 1.25), ({3: 1.0}, 0.5)]
        for probe, expected_distance in probes:
            hits = client.search(
                name,
                data=[probe],
                anns_field="emb",
                limit=2,
                search_params={"metric_type": metric, "params": {}},
                consistency_level="Strong",
            )
            assert len(hits) == 1, hits
            assert [hit["id"] for hit in hits[0]] == [2]
            assert hits[0][0]["distance"] == pytest.approx(expected_distance), (metric, probe, hits)
        assert list(client.get(name, ids=[1], output_fields=["id", "emb"], consistency_level="Strong")) == [
            {"id": 1, "emb": None}
        ]

    @pytest.mark.tags(CaseLabel.L1)
    def test_vector_load_fields_and_search_control(self, client, name):
        """
        target: F02 and F03 distinguish a vector schema from an explicitly vectorless one
        method: 1. Reject loading only scalar fields. 2. Load all fields and search the baseline rows.
        expected: scalar projection alone cannot be loaded, all valid vector paths find id 7
        """
        schema = client.create_schema(auto_id=False, enable_dynamic_field=False)
        schema.add_field("id", DataType.INT64, is_primary=True)
        schema.add_field("score", DataType.INT32)
        schema.add_field("tag", DataType.VARCHAR, max_length=32)
        schema.add_field("emb", DataType.FLOAT_VECTOR, dim=2)
        client.create_collection(name, schema=schema, consistency_level="Strong")
        rows = TestVectorlessLifecycle._baseline_rows()
        client.insert(name, [dict(row, emb=[float(row["id"]), 0.0]) for row in rows])
        client.flush(name)
        idx = client.prepare_index_params()
        idx.add_index("emb", index_type="FLAT", metric_type="L2")
        client.create_index(name, idx)
        with pytest.raises(MilvusException) as refusal:
            client.load_collection(name, load_fields=["id", "score", "tag"])
        assert refusal.value.code == 1100 and "does not contain vector field" in refusal.value.message
        assert client.get_load_state(name)["state"] == LoadState.NotLoad
        client.load_collection(name)
        assert read_rows(client, name, ["id", "score", "tag"]) == rows
        probe = [[7.0, 0.0]]
        with pytest.raises(MilvusException) as wrong_field:
            client.search(name, data=probe, anns_field="missing_ann", limit=1)
        reason = wrong_field.value.message.lower()
        assert "missing_ann" in reason and "field" in reason and "has no vector field" not in reason
        for options in ({}, {"anns_field": "emb"}):
            for inputs in ({"data": probe}, {"ids": [7]}):
                result = client.search(name, limit=1, output_fields=["score"], **inputs, **options)
                assert len(result) == 1
                assert [(hit["id"], hit["distance"], hit["entity"]["score"]) for hit in result[0]] == [(7, 0.0, 7)]
            req = AnnSearchRequest(probe, options.get("anns_field", ""), {"metric_type": "L2", "params": {}}, 1)
            hits = client.hybrid_search(name, [req], RRFRanker(), limit=1)
            assert len(hits) == 1 and [hit["id"] for hit in hits[0]] == [7]
            with closing(
                client.search_iterator(
                    name, data=probe, batch_size=1, filter="id == 7", search_params={"metric_type": "L2"}, **options
                )
            ) as iterator:
                assert [hit.id for hit in iterator.next()] == [7]
                assert not iterator.next()

    @pytest.mark.tags(CaseLabel.L1)
    def test_partition_key_load_fields(self, client, name):
        schema = client.create_schema(auto_id=False, enable_dynamic_field=False)
        schema.add_field("id", DataType.INT64, is_primary=True)
        schema.add_field("bucket", DataType.INT64, is_partition_key=True)
        schema.add_field("score", DataType.INT64)
        client.create_collection(name, schema=schema, num_partitions=2)
        rows = [{"id": 1, "bucket": 7, "score": 42}, {"id": 2, "bucket": 8, "score": 42}]
        assert client.insert(name, rows)["insert_count"] == len(rows)
        with pytest.raises(MilvusException) as refusal:
            client.load_collection(name, load_fields=["id", "score"])
        assert refusal.value.code == 1100 and "does not contain partition key field" in refusal.value.message
        assert client.get_load_state(name)["state"] == LoadState.NotLoad
        client.load_collection(name)
        before = client.describe_collection(name)["fields"]
        with pytest.raises(MilvusException) as refusal:
            client.drop_collection_field(name, field_name="bucket")
        assert refusal.value.code == 1100 and "cannot drop partition key field" in refusal.value.message
        assert client.describe_collection(name)["fields"] == before
        assert client.get_load_state(name)["state"] == LoadState.Loaded
        assert read_rows(client, name, ["id", "bucket", "score"]) == rows
        for row in rows:
            result = client.query(
                name, filter=f"bucket == {row['bucket']}", output_fields=["id", "score"], consistency_level="Strong"
            )
            assert result == [{"id": row["id"], "score": row["score"]}], (row, result)

    @pytest.mark.tags(CaseLabel.L1)
    @pytest.mark.parametrize("invalid", ["no_primary", "duplicate", "invalid_primary_type"])
    def test_create_rejection(self, client, name, invalid):
        schema = client.create_schema(auto_id=False)
        primary = DataType.FLOAT if invalid == "invalid_primary_type" else DataType.INT64
        schema.add_field("id", primary, is_primary=invalid != "no_primary")
        schema.add_field("score", DataType.INT64)
        if invalid == "duplicate":
            # PyMilvus marks both copies of a repeated primary field as primary keys.
            schema.add_field("score", DataType.INT64)
        error, code, reason = {
            "duplicate": (MilvusException, 1100, "duplicated field name score"),
            "no_primary": (PrimaryKeyException, 1, "Schema must have a primary key field"),
            "invalid_primary_type": (
                PrimaryKeyException,
                1,
                "Primary key type must be DataType.INT64 or DataType.VARCHAR",
            ),
        }[invalid]
        with pytest.raises(error) as refusal:
            client.create_collection(name, schema=schema, consistency_level="Strong")
        assert refusal.value.code == code and reason in refusal.value.message, refusal.value
        assert not client.has_collection(name)
        self._create_scalar(client, name)
        fields = client.describe_collection(name)["fields"]
        assert sorted(f["name"] for f in fields) == ["id", "score"]
        assert [f["name"] for f in fields if f.get("is_primary")] == ["id"]

    @pytest.mark.tags(CaseLabel.L1)
    def test_vectorless_search_iterator_consistency(self, client, name, record_property):
        """The iterator must send explicit Strong even when the collection defaults to Eventually."""
        schema = client.create_schema(auto_id=False, enable_dynamic_field=False)
        schema.add_field("id", DataType.INT64, is_primary=True)
        schema.add_field("emb", DataType.FLOAT_VECTOR, dim=2)
        idx = client.prepare_index_params()
        idx.add_index("emb", index_type="FLAT", metric_type="L2")
        client.create_collection(name, schema=schema, index_params=idx, consistency_level="Eventually")
        assert client.describe_collection(name)["consistency_level"] == common_pb2.Eventually
        assert client.insert(name, [{"id": 7, "emb": [1.0, 0.0]}])["insert_count"] == 1
        stub = client._get_connection()._stub
        with patch.object(stub, "Search", wraps=stub.Search) as search:
            with closing(
                client.search_iterator(
                    name,
                    data=[[1.0, 0.0]],
                    anns_field="emb",
                    batch_size=1,
                    search_params={"metric_type": "L2"},
                    consistency_level="Strong",
                )
            ) as iterator:
                page = iterator.next()
                assert [hit.id for hit in page] == [7]
                assert not iterator.next()
        calls = [call.args[0] for call in search.call_args_list if call.args[0].collection_name == name]
        assert calls
        flags = [(rpc.collection_name, rpc.use_default_consistency, rpc.consistency_level) for rpc in calls]
        record_property("iterator_search", repr((flags, [hit.id for hit in page])))
        for rpc in calls:
            assert not rpc.use_default_consistency and rpc.consistency_level == common_pb2.Strong

    @pytest.mark.tags(CaseLabel.L1)
    def test_vectorless_count_scope(self, client, name, record_property):
        """TC-L1-10. Match count(*) to the exact keys and inspect the actual Query RPC."""
        schema = client.create_schema(auto_id=False, enable_dynamic_field=False)
        schema.add_field("id", DataType.INT64, is_primary=True)
        schema.add_field("score", DataType.INT32)
        client.create_collection(name, schema=schema, consistency_level="Eventually")
        partitions = {
            "first": [{"id": 0, "score": 0}, {"id": 1, "score": 1}],
            "second": [{"id": 2, "score": 1}, {"id": 3, "score": 1}, {"id": 4, "score": 0}],
        }
        for partition, rows in partitions.items():
            client.create_partition(name, partition)
            assert client.insert(name, rows, partition_name=partition)["insert_count"] == len(rows)
        client.load_collection(name)
        stub = client._get_connection()._stub
        for expr, selected, keys in [
            ("", [], [0, 1, 2, 3, 4]),
            ("score == 1", [], [1, 2, 3]),
            ("score == 1", ["first"], [1]),
            ("score == 1", ["second"], [2, 3]),
            ("score == 2", ["second"], []),
        ]:
            options = {"partition_names": selected, "consistency_level": "Strong"}
            actual = client.query(name, filter=expr or "id >= 0", output_fields=["id"], **options)
            assert sorted(row["id"] for row in actual) == keys
            for timeout in (10, 30):
                with patch.object(stub, "Query", wraps=stub.Query) as query:
                    result = client.query(name, filter=expr, output_fields=["count(*)"], timeout=timeout, **options)
                assert result == [{"count(*)": len(keys)}] and type(result[0]["count(*)"]) is int, result
                assert query.called
                for call in query.call_args_list:
                    rpc = call.args[0]
                    assert rpc.collection_name == name and list(rpc.partition_names) == selected
                    assert rpc.expr == expr and list(rpc.output_fields) == ["count(*)"]
                    assert not rpc.use_default_consistency and rpc.consistency_level == common_pb2.Strong
                    assert call.kwargs["timeout"] == pytest.approx(timeout, abs=1)
                    record_property("count_rpc", repr((rpc.expr, selected, keys, call.kwargs["timeout"], result)))

    @pytest.mark.tags(CaseLabel.L1)
    @pytest.mark.parametrize("indexed", [False, True])
    def test_missing_vector_index_reload(self, client, name, indexed, record_property):
        """Distinguish a missing index from a collection with only a scalar index."""
        self._create_scalar(client, name)
        rows = [{"id": i, "score": i} for i in range(10)]
        client.insert(name, rows)
        if indexed:
            idx = client.prepare_index_params()
            idx.add_index("score", index_type="INVERTED")
            client.create_index(name, idx)
        client.load_collection(name)
        client.add_collection_field(name, field_name="emb", data_type=DataType.FLOAT_VECTOR, dim=4, nullable=True)
        before = client.list_indexes(name)
        assert before == (["score"] if indexed else [])
        assert client.get_load_state(name)["state"] == LoadState.Loaded
        assert read_rows(client, name, ["id", "score", "emb"]) == [dict(row, emb=None) for row in rows]
        record_property("before_release", repr((name, before, client.get_load_state(name))))
        client.release_collection(name)
        with pytest.raises(MilvusException) as error:
            client.load_collection(name)
        failed = client.get_load_state(name)
        record_property(
            "reload_denied", repr((client.list_indexes(name), failed, error.value.code, error.value.message))
        )
        assert client.list_indexes(name) == before
        assert error.value.code == (1100 if indexed else 700), error.value
        assert ("there is no vector index on field" if indexed else "index not found") in error.value.message
        assert failed["state"] == LoadState.NotLoad
        idx = client.prepare_index_params()
        idx.add_index("emb", index_type="FLAT", metric_type="L2")
        client.create_index(name, idx)
        client.load_collection(name)
        restored = read_rows(client, name, ["id", "score", "emb"])
        state = client.get_load_state(name)
        indexes = set(client.list_indexes(name))
        record_property("reload_restored", repr((indexes, state, restored)))
        assert state["state"] == LoadState.Loaded and indexes == set(before) | {"emb"}
        assert restored == [dict(row, emb=None) for row in rows]

    @pytest.mark.tags(CaseLabel.L2)
    def test_online_bitmap_rebuild(self, client, name, record_property):
        """Keep identical filtered results through online scalar index creation, drop and rebuild."""
        record_index_baseline(client, record_property)
        self._create_scalar(client, name)
        rows = [{"id": i, "score": i % 7} for i in range(INDEX_ROWS)]
        assert client.insert(name, rows)["insert_count"] == len(rows)
        client.flush(name)
        client.load_collection(name)
        idx = client.prepare_index_params()
        idx.add_index("score", index_type="BITMAP")
        expected = [row for row in rows if row["score"] == 3]

        def change(stage):
            if stage == "drop":
                client.drop_index(name, index_name="score")
            elif stage in ("create", "rebuild"):
                client.create_index(name, idx)
                assert self.wait_for_index_ready(client, name, "score", timeout=120)
                assert client.describe_index(name, "score")["index_type"] == "BITMAP"
            returned = time.monotonic()
            state = client.get_load_state(name)["state"].name
            record_property("bitmap_at_return", repr((stage, state)))
            assert state in ("Loaded", "Loading"), (stage, state)
            return returned

        with ThreadPoolExecutor(max_workers=1) as pool:
            for stage in ("baseline", "create", "drop", "rebuild"):
                states = []
                job = pool.submit(change, stage)
                while True:
                    finished = job.done()
                    if finished:
                        deadline = job.result() + 120
                    state = client.get_load_state(name)["state"].name
                    states.append(state)
                    assert state in ("Loaded", "Loading"), (stage, states)
                    assert read_rows(client, name, ["id", "score"], "score == 3") == expected
                    if finished:
                        assert time.monotonic() <= deadline, (stage, states)
                        if state == "Loaded":
                            break
                    time.sleep(0.01)
                record_property("bitmap_states", repr((stage, states)))
                indexed = stage in ("create", "rebuild")
                assert client.list_indexes(name) == (["score"] if indexed else [])
                assert client.get_load_state(name)["state"] == LoadState.Loaded

    @staticmethod
    def _check_transition_indexes(client, name, expected):
        """Check all surviving indexes, including those unrelated to the DDL operation."""
        assert sorted(client.list_indexes(name)) == sorted(expected)
        for field, kind in expected.items():
            info = client.describe_index(name, field)
            assert info and info["field_name"] == field and info["index_type"] == kind, info
            if field == "emb":
                assert info["metric_type"] == "L2", info

    @pytest.mark.tags(CaseLabel.L2)
    def test_vector_index_replacement(self, client, name, record_property):
        """Check that rejected online drop preserves search, then replace the index while released."""
        record_index_baseline(client, record_property)
        self._create_scalar(client, name)
        client.add_collection_field(name, field_name="emb", data_type=DataType.FLOAT_VECTOR, dim=2, nullable=True)
        rows = [{"id": i, "score": i, "emb": [float(i), 0.0]} for i in range(INDEX_ROWS)]
        assert client.insert(name, rows)["insert_count"] == len(rows)
        client.flush(name)
        for kind in ("FLAT", "IVF_FLAT"):
            idx = client.prepare_index_params()
            idx.add_index("emb", index_type=kind, metric_type="L2", params={"nlist": 1} if kind == "IVF_FLAT" else {})
            client.create_index(name, idx)
            assert self.wait_for_index_ready(client, name, "emb", timeout=120)
            client.load_collection(name)
            self._check_transition_indexes(client, name, {"emb": kind})
            assert client.get_load_state(name)["state"] == LoadState.Loaded
            if kind == "FLAT":
                before = client.search(name, data=[[7.0, 0.0]], anns_field="emb", limit=1, consistency_level="Strong")
                assert len(before) == 1, before
                assert [(hit["id"], hit["distance"]) for hit in before[0]] == [(7, 0.0)]
                with pytest.raises(MilvusException) as error:
                    client.drop_index(name, index_name="emb")
                assert error.value.code == 1100, error.value
                assert "vector index cannot be dropped on loaded collection" in error.value.message, error.value
                assert client.get_load_state(name)["state"] == LoadState.Loaded
                self._check_transition_indexes(client, name, {"emb": kind})
            hits = client.search(name, data=[[7.0, 0.0]], anns_field="emb", limit=1, consistency_level="Strong")
            assert len(hits) == 1, hits
            assert [(hit["id"], hit["distance"]) for hit in hits[0]] == [(7, 0.0)]
            if kind == "FLAT":
                client.release_collection(name)
                assert client.get_load_state(name)["state"] == LoadState.NotLoad
                client.drop_index(name, index_name="emb")
                assert not client.list_indexes(name)

    @pytest.mark.tags(CaseLabel.L1)
    @pytest.mark.parametrize("converted", [False, True], ids=["before_vector", "after_vector"])
    def test_scalar_ddl_across_vector_transition(self, client, name, converted, record_property):
        """Rebuild INVERTED and add/drop a scalar field on independent loaded schemas."""
        self._create_scalar(client, name)
        rows = [{"id": pk, "score": pk % 7} for pk in range(transition_rows(record_property))]
        assert client.insert(name, rows)["insert_count"] == len(rows)
        client.flush(name)
        client.load_collection(name)
        if converted:
            client.add_collection_field(name, field_name="emb", data_type=DataType.FLOAT_VECTOR, dim=4, nullable=True)
            vector = client.prepare_index_params()
            vector.add_index("emb", index_type="FLAT", metric_type="L2")
            client.create_index(name, vector)
            assert self.wait_for_index_ready(client, name, "emb", timeout=180)
        client.add_collection_field(name, field_name="note", data_type=DataType.INT64, nullable=True)
        expected = [dict(row, note=None) for row in rows if row["score"] == 3]
        expected_indexes = {"emb": "FLAT"} if converted else {}
        for stage in ("create", "drop", "rebuild"):
            if stage == "drop":
                client.drop_index(name, index_name="score")
                del expected_indexes["score"]
            else:
                scalar = client.prepare_index_params()
                scalar.add_index("score", index_type="INVERTED")
                client.create_index(name, scalar)
                assert self.wait_for_index_ready(client, name, "score", timeout=180)
                self._check_sealed_index(client, name, "score", len(rows))
                expected_indexes["score"] = "INVERTED"
            self._check_transition_indexes(client, name, expected_indexes)
            deadline = time.monotonic() + 60
            state = client.get_load_state(name)["state"]
            while state == LoadState.Loading and time.monotonic() < deadline:
                time.sleep(0.2)
                state = client.get_load_state(name)["state"]
            assert state == LoadState.Loaded
            assert read_rows(client, name, ["id", "score", "note"], "score == 3") == expected
        client.drop_collection_field(name, field_name="note")
        self._check_transition_indexes(client, name, expected_indexes)
        assert "note" not in {field["name"] for field in client.describe_collection(name)["fields"]}
        assert read_rows(client, name, ["id", "score"]) == rows
        if converted:
            assert read_rows(client, name, ["id", "emb"]) == [{"id": r["id"], "emb": None} for r in rows]

    @pytest.mark.tags(CaseLabel.L1)
    def test_online_vector_mutation_ledger(self, client, name, record_property):
        """Verify every acknowledged scalar mutation while the new vector index is unavailable."""
        self._create_scalar(client, name, score_type=DataType.INT32)
        client.load_collection(name, replica_number=1)
        assert len(client.describe_replica(name)) == 1

        def snapshot(stage):
            schema = client.describe_collection(name)
            state = client.get_load_state(name)
            indexes = [client.describe_index(name, index) for index in client.list_indexes(name)]
            record_property("mutation_stage", repr((time.time_ns(), stage, schema, state, indexes)))
            assert state["state"] == LoadState.Loaded
            types = {"id": DataType.INT64, "score": DataType.INT32}
            if stage in ("unindexed", "searchable"):
                types["emb"] = DataType.FLOAT_VECTOR
                [emb] = [field for field in schema["fields"] if field["name"] == "emb"]
                assert emb["nullable"] and int(emb["params"]["dim"]) == 4
            assert {field["name"]: field["type"] for field in schema["fields"]} == types
            if stage == "searchable":
                [index] = indexes
                assert index["field_name"] == "emb" and index["state"] == "Finished"
                assert index["index_type"] == "FLAT" and index["metric_type"] == "L2"
            else:
                assert indexes == []
            return schema

        def mutate(operation, **payload):
            trace = uuid4().hex
            response = operation(name, client_request_id=trace, **payload)
            record_property("mutation_ack", repr((time.time_ns(), trace, operation.__name__, payload, response)))
            return response

        def search():
            trace = uuid4().hex
            record_property("mutation_probe", repr((time.time_ns(), trace, name, "emb", probe, 1)))
            try:
                result = client.search(
                    name,
                    data=[probe],
                    anns_field="emb",
                    limit=1,
                    consistency_level="Strong",
                    timeout=10,
                    client_request_id=trace,
                )
            except MilvusException as failure:
                record_property("mutation_rejection", repr((trace, failure.code, failure.message)))
                raise
            record_property("mutation_hits", repr((trace, result)))
            return result

        columns = {f["name"]: f["type"] for f in snapshot("scalar")["fields"]}
        assert columns == {"id": DataType.INT64, "score": DataType.INT32}
        rows = [{"id": i, "score": i} for i in range(1000)]
        assert mutate(client.insert, data=rows[:800])["insert_count"] == 800
        client.flush(name)
        assert mutate(client.insert, data=rows[800:])["insert_count"] == 200
        assert read_rows(client, name, ["id", "score"]) == rows
        sealed = client.query(name, filter="id >= 0", output_fields=["id"], ignore_growing=True)
        assert sorted(row["id"] for row in sealed) == list(range(800))
        client.add_collection_field(name, field_name="emb", data_type=DataType.FLOAT_VECTOR, dim=4, nullable=True)
        assert client.get_load_state(name)["state"] == LoadState.Loaded
        assert client.list_indexes(name) == []
        assert any(f["name"] == "emb" and f["nullable"] for f in snapshot("unindexed")["fields"])
        fields = ["id", "score", "emb"]
        expected = [dict(row, emb=None) for row in rows]
        assert read_rows(client, name, fields) == expected
        probe = [1.0, 0.0, 0.0, 0.0]
        with pytest.raises(MilvusException) as error:
            search()
        assert error.value.code == 2027 and "is not loaded" in error.value.message
        record_property("pre_index_rejection", repr(error.value))
        assert "field index of the field" in error.value.message
        expected.append({"id": 1000, "score": 1000, "emb": probe})
        assert mutate(client.insert, data=expected[-1:])["insert_count"] == 1
        expected[999]["score"] = 1999
        assert mutate(client.upsert, data=expected[999:1000])["upsert_count"] == 1
        assert mutate(client.delete, ids=list(range(200)))["delete_count"] == 200
        gate = Barrier(2, timeout=10)

        def read(point):
            gate.wait()
            if point:
                result = client.get(
                    name, ids=list(range(1001)), output_fields=fields, consistency_level="Strong", timeout=30
                )
                return sorted(result, key=lambda row: row["id"])
            return read_rows(client, name, fields)

        with ThreadPoolExecutor(max_workers=2) as pool:
            results = list(pool.map(read, [True, False]))
        truth = {row["id"]: row for row in expected[200:]}
        for method, actual in zip(("get", "query"), results):
            observed = {row["id"]: row for row in actual}
            delta = {
                pk: (truth.get(pk), observed.get(pk))
                for pk in truth.keys() | observed.keys()
                if truth.get(pk) != observed.get(pk)
            }
            record_property("strong_read", repr((method, actual, delta, len(actual) - len(observed))))
        assert results[0] == results[1] == expected[200:]
        record_property("pre_index_ledger", repr({"rows": len(results[0]), "schema": client.describe_collection(name)}))
        idx = client.prepare_index_params()
        idx.add_index("emb", index_type="FLAT", metric_type="L2")
        started = time.monotonic()
        client.create_index(name, idx)
        deadline = time.monotonic() + 120
        while True:
            try:
                hits = search()
                break
            except MilvusException as exc:
                if exc.code != 2027 or time.monotonic() >= deadline:
                    raise
                time.sleep(1)
        assert time.monotonic() <= deadline, "Search exceeded the 120-second readiness window"
        record_property("first_search_seconds", time.monotonic() - started)
        snapshot("searchable")
        assert len(hits) == 1, hits
        assert [(hit["id"], hit["distance"]) for hit in hits[0]] == [(1000, 0.0)]
        assert read_rows(client, name, fields) == expected[200:]
        assert client.get_load_state(name)["state"] == LoadState.Loaded
        searchable = {"id": 1001, "score": 1001, "emb": [2.0, 0.0, 0.0, 0.0]}
        assert mutate(client.insert, data=[searchable])["insert_count"] == 1
        expected.append(searchable)
        assert read_rows(client, name, fields) == expected[200:]
        client.drop_collection_field(name, field_name="emb")
        assert client.get_load_state(name)["state"] == LoadState.Loaded
        assert client.list_indexes(name) == []
        snapshot("dropped")
        final_row = {"id": 1002, "score": 1002}
        assert mutate(client.insert, data=[final_row])["insert_count"] == 1
        scalar = [{"id": row["id"], "score": row["score"]} for row in expected[200:]]
        assert read_rows(client, name, ["id", "score"]) == scalar + [final_row]
        with pytest.raises(MilvusException) as rejected:
            client.search(name, data=[probe], limit=1)
        assert_no_vector_error(rejected.value, name)

    @pytest.mark.tags(CaseLabel.L1)
    def test_nullable_scalar_default(self, client, name, record_property):
        """Distinguish omitted fields, explicit NULL and ordinary values on insert and full upsert."""
        schema = client.create_schema(auto_id=False, enable_dynamic_field=False)
        schema.add_field("id", DataType.INT64, is_primary=True)
        schema.add_field("score", DataType.INT64, nullable=True, default_value=42)
        actual = (client.get_server_version(), pymilvus.__version__)
        record_property("explicit_null_versions", repr(actual))
        check_versions(actual[0])
        client.create_collection(name, schema=schema, consistency_level="Strong")
        client.load_collection(name)
        expected = []
        # On new keys both omission and explicit NULL use the configured default.
        expected_scores = (42, 42, 7)
        for offset, write in [(0, client.insert), (3, client.upsert)]:
            for i, payload in enumerate([{}, {"score": None}, {"score": 7}]):
                row = {"id": offset + i, **payload}
                record_property("default_request", repr((write.__name__, row)))
                response = write(name, [row])
                record_property("default_response", repr(response))
                assert response["insert_count" if offset == 0 else "upsert_count"] == 1
                expected.append({"id": offset + i, "score": expected_scores[i]})
                actual_rows = read_rows(client, name, ["id", "score"])
                record_property("default_read", repr((write.__name__, offset + i, actual_rows)))
                assert actual_rows == expected


class TestVectorlessDiagnostics(VectorlessTestBase):
    """Verify full upserts across vector schema changes."""

    @pytest.mark.parametrize(
        "phase",
        [
            pytest.param("stable", marks=pytest.mark.tags(CaseLabel.L2)),
            pytest.param("after_drop", marks=pytest.mark.tags(CaseLabel.L2)),
        ],
    )
    def test_full_upsert_with_old_schema_during_vector_drop(
        self, vectorless_schema_transition_checkpoint, record_property, phase
    ):
        """Check the first wire response with a stable schema or a field dropped just before the write."""
        checkpoint = vectorless_schema_transition_checkpoint
        client = self._client()
        name = cf.gen_collection_name_by_testcase_name()
        schema = client.create_schema(auto_id=False)
        schema.add_field("id", DataType.INT64, is_primary=True)
        schema.add_field("score", DataType.INT32)
        schema.add_field("emb", DataType.FLOAT_VECTOR, dim=2, nullable=True)
        indexes = client.prepare_index_params()
        indexes.add_index("emb", index_type="FLAT", metric_type="L2")
        self._create_for_test(client, name, schema=schema, index_params=indexes, consistency_level="Strong")
        client.load_collection(name)
        seed = {"id": 1, "score": 1, "emb": [1.0, 0.0]}
        assert client.insert(name, [seed])["insert_count"] == 1
        [initial] = read_rows(client, name, list(seed))
        assert dict(initial, emb=list(initial["emb"])) == seed
        outcome = checkpoint.run_full_upsert(
            client=client,
            collection=name,
            phase=phase,
            dropped_field="emb",
            row={"id": 1, "score": 7},
        )
        record_property("upsert_wire", repr((phase, outcome)))
        assert outcome["sdk_filled_null"], outcome
        if phase == "after_drop":
            assert "emb" not in {f["name"] for f in client.describe_collection(name)["fields"]}
        assert outcome["first_code"] != 1100, outcome
        assert outcome["first_code"] in ({0} if phase == "stable" else {0, 109}), outcome
        # Read before any fresh retry to detect partial application of a rejected write.
        assert read_rows(client, name, ["id", "score"]) == [{"id": 1, "score": 7 if outcome["first_code"] == 0 else 1}]
        if phase == "stable":
            assert read_rows(client, name, ["id", "score", "emb"]) == [{"id": 1, "score": 7, "emb": None}]
        if outcome["first_code"] == 109:
            with closing(self._client(dedicated=True)) as fresh:
                ack = fresh.upsert(name, [{"id": 1, "score": 7}], timeout=20)
            record_property("upsert_recovery", repr((phase, ack)))
            assert ack["upsert_count"] == 1 and list(ack["ids"]) == [1], ack
            assert read_rows(client, name, ["id", "score"]) == [{"id": 1, "score": 7}]

    @pytest.mark.tags(CaseLabel.L2)
    def test_full_upsert_during_vector_schema_churn(self):
        """TC-L2-03. Black-box regression for the historical concurrent DDL path."""
        from threading import Event

        client = self._client()
        name = cf.gen_collection_name_by_testcase_name()
        self._create(client, name, num_shards=2)
        for start in range(0, 10000, 1000):
            batch = [{"id": i, "score": i, "tag": "baseline"} for i in range(start, start + 1000)]
            assert client.insert(name, batch)["insert_count"] == len(batch)
            client.flush(name)
        client.load_collection(name)
        client.add_collection_field(name, field_name="emb_0", data_type=DataType.FLOAT_VECTOR, dim=8, nullable=True)
        rounds = 12
        stop = Event()
        ddl_started = Event()
        writer_ready = Event()

        writes = []
        changes = []

        def check_ack(ack):
            assert ack["upsert_count"] == 1 and list(ack["ids"]) == [20000], ack

        def write():
            successful = 0
            conflicts = 0
            stable_row = {"id": 20000, "score": 0, "tag": "stable"}
            check_ack(client.upsert(name, [stable_row], timeout=20))
            assert read_rows(client, name, list(stable_row), "id == 20000") == [stable_row]
            writer_ready.set()
            assert ddl_started.wait(25)
            while not stop.is_set():
                attempted = {"id": 20000, "score": successful + 1, "tag": "during"}
                started = time.monotonic_ns()
                try:
                    check_ack(client.upsert(name, [attempted], timeout=20))
                except MilvusException as error:
                    writes.append((started, time.monotonic_ns()))
                    assert error.code == 109, error
                    assert read_rows(client, name, ["id", "score", "tag"], "id == 20000") == [
                        {"id": 20000, "score": successful, "tag": "during" if successful else "stable"}
                    ]
                    conflicts += 1
                else:
                    writes.append((started, time.monotonic_ns()))
                    successful += 1
                    assert read_rows(client, name, ["id", "score", "tag"], "id == 20000") == [attempted]
            return successful, conflicts

        def change(add, field, barrier):
            barrier.wait(timeout=10)
            started = time.monotonic_ns()
            if add:
                client.add_collection_field(
                    name, field_name=field, data_type=DataType.FLOAT_VECTOR, dim=8, nullable=True, timeout=30
                )
            else:
                client.drop_collection_field(name, field_name=field, timeout=30)
            changes.append((started, time.monotonic_ns()))

        with ThreadPoolExecutor(max_workers=3) as pool:
            writer = pool.submit(write)
            try:
                assert writer_ready.wait(25), "Stable Full Upsert did not complete"
                ddl_started.set()
                for i in range(rounds):
                    barrier = Barrier(2)
                    added = pool.submit(change, True, f"emb_{i + 1}", barrier)
                    dropped = pool.submit(change, False, f"emb_{i}", barrier)
                    added.result(timeout=45)
                    dropped.result(timeout=45)
            finally:
                stop.set()
            successful, conflicts = writer.result(timeout=30)
        assert successful + conflicts == len(writes)
        assert any(w0 < d1 and d0 < w1 for w0, w1 in writes for d0, d1 in changes), "No Upsert overlapped a DDL call"
        fields = client.describe_collection(name)["fields"]
        assert sorted(field["name"] for field in fields) == sorted(["id", "score", "tag", f"emb_{rounds}"])
        # Cover the entire key space, including unexpected writes between the baseline and the probe.
        assert read_rows(client, name, ["id", "score", "tag"], "id >= 10000") == [
            {"id": 20000, "score": successful, "tag": "during" if successful else "stable"}
        ]
        assert read_rows(client, name, ["id", "score", "tag"], "id < 10000") == [
            {"id": i, "score": i, "tag": "baseline"} for i in range(10000)
        ]
        check_ack(client.upsert(name, [{"id": 20000, "score": -1, "tag": "fresh"}], timeout=20))
        assert read_rows(client, name, ["id", "score", "tag"], "id >= 10000") == [
            {"id": 20000, "score": -1, "tag": "fresh"}
        ]


@pytest.fixture
def vectorless_schema_transition_checkpoint(monkeypatch):
    """Run the actual SDK request once and capture its first server status."""

    # PyMilvus wraps ordinary exceptions and may retry a schema mismatch. Stop after the first wire response.
    class FirstResponse(BaseException):
        pass

    class Checkpoint:
        def run_full_upsert(self, *, client, collection, phase, dropped_field, row):
            schema = client.describe_collection(collection)
            assert dropped_field in {field["name"] for field in schema["fields"] if field.get("nullable")}
            stub = client._get_connection()._stub
            rpc = stub.Upsert
            seen = {}

            def intercept(request, *args, **kwargs):
                fields = [field for field in request.fields_data if field.field_name == dropped_field]
                seen["sdk_filled_null"] = len(fields) == 1 and list(fields[0].valid_data) == [False]
                if phase == "after_drop":
                    client.drop_collection_field(collection, field_name=dropped_field, timeout=15)
                response = rpc(request, *args, **kwargs)
                seen["first_code"] = response.status.code or response.status.error_code
                if not seen["first_code"]:
                    seen["ack"] = (response.upsert_cnt, list(response.IDs.int_id.data))
                    assert seen["ack"] == (1, [row["id"]])
                raise FirstResponse

            def upsert():
                with pytest.raises(FirstResponse):
                    client.upsert(collection, [row], timeout=40)

            with monkeypatch.context() as patch:
                patch.setattr(stub, "Upsert", intercept)
                upsert()
            return seen

    return Checkpoint()
