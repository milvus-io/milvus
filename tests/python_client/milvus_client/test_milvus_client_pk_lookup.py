"""End-to-end PK semantics across writes, sealing, index changes and schema evolution."""

import json
import os
import random
import time

import pytest
from base.client_v2_base import TestMilvusClientV2Base
from common.common_type import CaseLabel
from common.pk_lookup_oracle import (
    assert_filtered_search,
    assert_index_coverage,
    assert_lifecycle_indexes_preserved,
    assert_rows,
    assert_version,
    assert_visible,
    check_within_query_window,
    create_pk_collection,
    make_row,
    pk_value,
    query_window,
    reload_collection,
    wait_for_lifecycle_indexes,
    wait_for_user_pk_coverage,
)
from pymilvus import DataType, MilvusException

PK_TYPES = [DataType.INT64, DataType.VARCHAR]


def _scrambled(dtype, n):
    ids = list(range(n))
    random.Random(56178).shuffle(ids)
    return [make_row(dtype, i) for i in ids]


def _check_iterator(client, name, expected, batch_size, expr=""):
    iterator = client.query_iterator(name, filter=expr, batch_size=batch_size, output_fields=["id", "row_token"])
    pending = dict(expected)
    previous = None
    try:
        while page := iterator.next():
            assert len(page) <= batch_size
            for row in page:
                key = row["id"]
                assert key in pending, f"unexpected or repeated key {key}"
                assert previous is None or previous < key, f"PK order regressed: {previous!r} -> {key!r}"
                previous = key
                assert pending.pop(key) == row["row_token"], key
    finally:
        iterator.close()
    assert not pending, f"missing {len(pending)} keys"


def _check_large_iterator(client, name, expected):
    check_within_query_window(lambda size: _check_iterator(client, name, expected, size), batch_size=2048)

    # Only deployments with an explicit Proxy management URL opt into the exact boundary check.
    if os.getenv("MILVUS_MANAGEMENT_URI"):
        window = query_window()
        result = client.query(name, filter="", offset=window - 1, limit=1, output_fields=["id"])
        assert [row["id"] for row in result] == sorted(expected)[window - 1 : window]
        with pytest.raises(MilvusException, match="max query result window"):
            client.query(name, filter="", offset=window, limit=1, output_fields=["id"])


class TestMilvusClientPKLookup(TestMilvusClientV2Base):
    @pytest.mark.tags(CaseLabel.L0)
    @pytest.mark.parametrize("dtype", PK_TYPES)
    def test_pk_lookup_unique_lifecycle(self, dtype):
        """Verify empty, single-row and mixed writes before and after sealing and reload."""
        client = self._client()
        name = create_pk_collection(self, client, dtype)
        rows = [make_row(dtype, i) for i in (30, 10, 20, 2, 100)]
        missing = [pk_value(dtype, 11)]
        assert_visible(client, name, [], missing)
        client.insert(name, rows[:1])
        assert_visible(client, name, rows[:1], missing)
        client.flush(name)

        def sealed_ids(timeout):
            sealed = client.query(name, filter="", limit=6, output_fields=["id"], ignore_growing=True, timeout=timeout)
            return [row["id"] for row in sealed]

        # Flush persists the first batch before QueryView necessarily serves it.
        first = [rows[0]["id"]]
        deadline = time.monotonic() + 60
        while (remaining := deadline - time.monotonic()) > 0:
            if ids := sealed_ids(remaining):
                assert ids == first, f"unexpected sealed IDs: {ids}"
                break
            time.sleep(0.2)
        else:
            pytest.fail(f"first PK {first} not served from a sealed segment within 60s")
        client.insert(name, rows[1:])
        assert_visible(client, name, rows, missing)
        assert sealed_ids(10) == first, "expected only the first PK in sealed segments during the mixed read"
        client.flush(name)
        assert_visible(client, name, rows, missing)
        reload_collection(client, name)
        assert_visible(client, name, rows, missing)

    @pytest.mark.tags(CaseLabel.L0)
    @pytest.mark.parametrize("dtype", PK_TYPES)
    def test_pk_lookup_upsert_delete_visibility(self, dtype):
        """Check the updated, deleted and untouched PK with both old and current predicates."""
        client = self._client()
        name = create_pk_collection(self, client, dtype)
        keep, old, deleted = [make_row(dtype, i) for i in (30, 10, 20)]
        assert client.insert(name, [keep, old, deleted])["insert_count"] == 3
        client.flush(name)
        assert_visible(client, name, [keep, old, deleted])
        for row in (old, deleted):
            assert_version(client, name, row, visible=True)
        new = make_row(dtype, 10, 2)
        assert client.upsert(name, [new])["upsert_count"] == 1
        assert_visible(client, name, [keep, new, deleted])
        assert_version(client, name, old, visible=False)
        assert_version(client, name, new, visible=True)
        assert_version(client, name, deleted, visible=True)
        assert client.delete(name, ids=[deleted["id"]])["delete_count"] == 1
        for reload in (False, True):
            if reload:
                client.flush(name)
                reload_collection(client, name)
            assert_visible(client, name, [keep, new], [deleted["id"]])
            assert_version(client, name, new, visible=True)
            for row in (old, deleted):
                assert_version(client, name, row, visible=False)

    @pytest.mark.tags(CaseLabel.L1)
    @pytest.mark.parametrize("dtype", PK_TYPES)
    def test_pk_lookup_threshold(self, dtype):
        """Check SDK results at the default threshold. Integration tests cover both sides."""
        size = 1024
        client = self._client()
        name = create_pk_collection(self, client, dtype)
        rows = _scrambled(dtype, size)
        client.insert(name, rows)
        client.flush(name)
        reload_collection(client, name)
        assert_visible(client, name, rows, [pk_value(dtype, size)])

    @pytest.mark.tags(CaseLabel.L1)
    @pytest.mark.parametrize("dtype", PK_TYPES)
    def test_pk_lookup_filters_and_cursor(self, dtype):
        """Use native PK ordering for range endpoints and exhaust small iterator pages."""
        client = self._client()
        name = create_pk_collection(self, client, dtype)
        rows = _scrambled(dtype, 31)
        client.insert(name, rows)
        client.flush(name)
        assert_visible(client, name, rows, [pk_value(dtype, 99)])
        keys = sorted(r["id"] for r in rows)
        lo, hi = keys[4], keys[13]
        expr = f"id >= {json.dumps(lo)} and id < {json.dumps(hi)}"
        expected = {r["id"]: r for r in rows if lo <= r["id"] < hi}
        assert_rows(client.query(name, filter=expr, output_fields=["*"]), expected)
        assert_filtered_search(client, name, expr, expected, rows[0]["vector"])
        assert_filtered_search(client, name, expr, expected, rows[0]["vector"], top_k=3)
        for size in (1, 2, 3):
            _check_iterator(client, name, {k: v["row_token"] for k, v in expected.items()}, size, expr)

    @pytest.mark.tags(CaseLabel.L1)
    @pytest.mark.parametrize(
        "dtype,kind",
        [
            (DataType.INT64, "STL_SORT"),
            (DataType.INT64, "INVERTED"),
            (DataType.VARCHAR, "TRIE"),
            (DataType.VARCHAR, "INVERTED"),
        ],
    )
    def test_pk_lookup_user_index_lifecycle(self, dtype, kind):
        """Keep mutations visible while both indexes coexist and after dropping the user index."""
        client = self._client()
        name = create_pk_collection(self, client, dtype)
        rows = _scrambled(dtype, 4096)
        assert client.insert(name, rows)["insert_count"] == len(rows)
        client.flush(name)
        missing = pk_value(dtype, 4096)

        def check_indexes(created):
            expected = ["user_pk"] if created else []
            assert sorted(client.list_indexes(name)) == sorted(["vector", *expected])
            assert client.list_indexes(name, field_name="id") == expected

        check_indexes(False)
        assert_visible(client, name, rows, [missing])
        client.release_collection(name)
        params = client.prepare_index_params()
        params.add_index("id", index_type=kind, index_name="user_pk")
        client.create_index(name, params)
        client.load_collection(name)
        check_indexes(True)
        assert_index_coverage(client.describe_index(name, "user_pk"), "id", kind, len(rows))
        original = wait_for_lifecycle_indexes(client, name, len(rows))
        assert_visible(client, name, rows, [missing])
        old, deleted = make_row(dtype, 10), make_row(dtype, 20)
        new = make_row(dtype, 10, 2)
        for row in (old, deleted):
            assert_version(client, name, row, visible=True)
        assert client.upsert(name, [new])["upsert_count"] == 1
        assert_version(client, name, old, visible=False)
        assert_version(client, name, new, visible=True)
        assert client.delete(name, ids=[deleted["id"]])["delete_count"] == 1
        remaining = [r for r in rows if r["id"] not in (old["id"], deleted["id"])] + [new]

        def check_mutations():
            assert_visible(client, name, remaining, [missing, deleted["id"]], affected=[new["id"]])
            assert_version(client, name, new, visible=True)
            for stale in (old, deleted):
                assert_version(client, name, stale, visible=False)

        check_mutations()
        client.flush(name)
        # Upsert adds a physical row. The two tombstones do not shrink the original L1.
        physical_rows = len(rows) + 1
        flushed = wait_for_lifecycle_indexes(client, name, physical_rows, original)
        wait_for_user_pk_coverage(client, name, kind, physical_rows)
        reload_collection(client, name)
        check_indexes(True)
        assert_index_coverage(client.describe_index(name, "user_pk"), "id", kind, physical_rows)
        check_mutations()
        client.release_collection(name)
        assert_lifecycle_indexes_preserved(flushed)
        client.drop_index(name, "user_pk")
        assert_lifecycle_indexes_preserved(flushed)
        client.load_collection(name)
        assert_lifecycle_indexes_preserved(flushed)
        check_indexes(False)
        check_mutations()

    @pytest.mark.tags(CaseLabel.L1)
    @pytest.mark.parametrize("dtype", PK_TYPES)
    def test_pk_lookup_batch_delete_reinsert(self, dtype):
        """Repeated mixed hit/miss deletes followed by partial reinsertion expose only new versions."""
        client = self._client()
        name = create_pk_collection(self, client, dtype)
        rows = _scrambled(dtype, 4096)
        assert client.insert(name, rows)["insert_count"] == len(rows)
        client.flush(name)
        assert_visible(client, name, rows, [pk_value(dtype, i) for i in (4096, 4098)])
        deleted = [pk_value(dtype, i) for i in range(0, 4100, 2)]
        set_deleted = set(deleted)
        keep = [r for r in rows if r["id"] not in set_deleted]
        for _ in range(2):
            client.delete(name, ids=deleted)
            assert_visible(client, name, keep, deleted)
        fresh = [make_row(dtype, i, 2) for i in range(0, 4096, 4)]
        assert client.insert(name, fresh)["insert_count"] == len(fresh)
        missing = set_deleted - {r["id"] for r in fresh}
        probes = [0, 2048, 4092]
        for reload in (False, True):
            if reload:
                client.flush(name)
                reload_collection(client, name)
            assert_visible(client, name, keep + fresh, missing, affected=[pk_value(dtype, i) for i in probes])
            for i in probes:
                assert_version(client, name, make_row(dtype, i, 2), visible=True)
                assert_version(client, name, make_row(dtype, i), visible=False)

    @pytest.mark.tags(CaseLabel.L2)
    @pytest.mark.parametrize("dtype", PK_TYPES)
    def test_pk_lookup_large_iterator(self, dtype):
        """Stream 100k PKs in order, including long common prefixes for VARCHAR."""
        client = self._client()
        name = create_pk_collection(self, client, dtype)
        prefix = "common" * 32
        ids = list(range(100_000))
        random.Random(56178).shuffle(ids)
        expected = {}
        for offset in range(0, len(ids), 5000):
            rows = [make_row(dtype, i, prefix=prefix) for i in ids[offset : offset + 5000]]
            client.insert(name, rows)
            expected.update({row["id"]: row["row_token"] for row in rows})
        client.flush(name)
        reload_collection(client, name)
        _check_large_iterator(client, name, expected)

    @pytest.mark.tags(CaseLabel.L2)
    @pytest.mark.parametrize("dtype", PK_TYPES)
    def test_pk_lookup_stats_coexist(self, dtype):
        """Intersect text, JSON and PK predicates on one flushed batch."""
        client = self._client()
        name = create_pk_collection(self, client, dtype, stats=True)
        rows = [
            dict(row, body="orange" if i % 2 else "apple", attrs={"bucket": i % 3})
            for i, row in enumerate(_scrambled(dtype, 2048))
        ]
        client.insert(name, rows)
        client.flush(name)
        reload_collection(client, name)
        keys = [r["id"] for r in rows[:40]]
        expr = f"""id in {json.dumps(keys)} and TEXT_MATCH(body, "apple") and attrs["bucket"] == 1"""
        expected = {r["id"]: r for r in rows[:40] if r["body"] == "apple" and r["attrs"]["bucket"] == 1}
        assert len(expected) == 6
        assert_rows(client.query(name, filter=expr, output_fields=["*"]), expected)
        assert_filtered_search(client, name, expr, expected, rows[0]["vector"])

    @pytest.mark.tags(CaseLabel.L2)
    @pytest.mark.parametrize("dtype", PK_TYPES)
    @pytest.mark.parametrize("distribution", ["contiguous", "random"])
    def test_pk_lookup_delete_distribution(self, dtype, distribution):
        """Verify zero, partial and full deletion across two partitions."""
        client = self._client()
        name = create_pk_collection(self, client, dtype)
        rows = [make_row(dtype, i) for i in range(4096)]
        partitions = {"p0": rows[::2], "p1": rows[1::2]}
        for partition, batch in partitions.items():
            client.create_partition(name, partition)
            client.insert(name, batch, partition_name=partition)

        def check_partitions(deleted):
            # Keep the original assignment independent of deletion order.
            assert_visible(client, name, [row for row in rows if row["id"] not in deleted], deleted)
            for partition, batch in partitions.items():
                surviving = [row for row in batch if row["id"] not in deleted]
                owned = {row["id"] for row in batch}
                foreign = [row["id"] for row in rows if row["id"] not in owned and row["id"] not in deleted][:3]
                missing = (owned & deleted).union(foreign)
                assert_visible(client, name, surviving, missing, partition=partition, affected=foreign)

        client.flush(name)
        reload_collection(client, name)
        client.delete(name, ids=[pk_value(dtype, 4096)])
        check_partitions(set())
        if distribution == "random":
            random.Random(56178).shuffle(rows)
        else:
            # VARCHAR keys are not zero-padded. Delete a prefix in PK order.
            rows.sort(key=lambda row: row["id"])
            assert max(row["id"] for row in rows[:2048]) < min(row["id"] for row in rows[2048:])
        ids = [r["id"] for r in rows]
        for start in (0, 2048):
            for offset in range(start, start + 2048, 512):
                client.delete(name, ids=ids[offset : offset + 512])
            client.flush(name)
            reload_collection(client, name)
            check_partitions(set(ids[: start + 2048]))

    @pytest.mark.tags(CaseLabel.L2)
    @pytest.mark.parametrize("dtype", PK_TYPES)
    def test_pk_lookup_column_readd(self, dtype):
        """A replacement field must use its new default for untouched historical rows."""
        client = self._client()
        name = create_pk_collection(self, client, dtype, extra=True)
        rows = [dict(make_row(dtype, i), extra=500 + i) for i in (30, 10, 20)]
        client.insert(name, rows)
        client.flush(name)
        client.drop_collection_field(name, "extra")
        client.add_collection_field(name, field_name="extra", data_type=DataType.INT64, nullable=True, default_value=7)
        fresh = dict(make_row(dtype, 40), extra=40)
        changed = dict(make_row(dtype, 10, 2), extra=10)
        client.insert(name, [fresh])
        client.upsert(name, [changed])
        expected = [dict(rows[0], extra=7), changed, dict(rows[2], extra=7), fresh]

        def check_replacement():
            assert_visible(client, name, expected, affected=[fresh["id"], changed["id"]])
            assert_version(client, name, rows[1], visible=False)
            for row in expected:
                assert_version(client, name, row, visible=True, fields=("extra",))
            for old in rows:
                assert_version(client, name, old, visible=False, fields=("extra",))

        check_replacement()
        client.flush(name)
        reload_collection(client, name)
        check_replacement()

    @pytest.mark.tags(CaseLabel.L3)
    @pytest.mark.skip(
        reason="https://github.com/milvus-io/milvus/issues/57568 - BM25 QueryView stalls after rapid flushes"
    )
    def test_pk_lookup_bm25_rapid_refresh(self):
        """Run on StorageV3 with auto PK readiness and the Proxy management endpoint."""
        from common import common_func as cf
        from common.compaction_utils import management_get
        from pymilvus import Function, FunctionType
        from pymilvus.client.grpc_handler import check_status
        from pymilvus.client.prepare import Prepare

        client = self._client()
        name = cf.gen_unique_str("pk_bm25_refresh")
        schema = client.create_schema(auto_id=False, enable_dynamic_field=False)
        schema.add_field("id", DataType.INT64, is_primary=True)
        schema.add_field("vec", DataType.FLOAT_VECTOR, dim=8)
        schema.add_field("body", DataType.VARCHAR, max_length=512, enable_analyzer=True)
        indexes = client.prepare_index_params()
        indexes.add_index("vec", index_type="FLAT", metric_type="L2")
        for n in range(3):
            schema.add_field(f"feature{n}", DataType.FLOAT_VECTOR, dim=64)
            indexes.add_index(
                f"feature{n}", index_type="HNSW", metric_type="L2", params={"M": 24, "efConstruction": 140}
            )
        schema.add_field("sparse", DataType.SPARSE_FLOAT_VECTOR)
        schema.add_function(Function("bm25_fn", FunctionType.BM25, ["body"], ["sparse"]))
        indexes.add_index("sparse", index_type="SPARSE_INVERTED_INDEX", metric_type="BM25")
        self.create_collection(
            client, name, schema=schema, index_params=indexes, num_shards=1, consistency_level="Strong"
        )
        handler = client._get_connection()
        cid = client.describe_collection(name)["collection_id"]

        def search(inserted):
            hits = client.search(name, data=["apple pear"], anns_field="sparse", limit=2, timeout=15)[0]
            ids = [hit["id"] for hit in hits]
            assert len(ids) == len(set(ids)) == 2, ids
            assert all(0 <= pk < inserted for pk in ids), (ids, inserted)

        def serving_ids():
            return {seg.segmentID for seg in handler.get_query_segment_info(name, timeout=10) if seg.nodeIds}

        def active_segments():
            segments = management_get("/api/v1/_dc/segments", {"in": "dc", "collection_id": cid}, timeout=10)
            return {
                int(s["segment_id"]): (int(s["num_of_rows"]), s.get("pk_lookup_ready"))
                for s in segments
                if int(s["collection_id"]) == cid
                and s["state"] == "Flushed"
                and s["level"] == "L1"
                and not s.get("is_invisible")
                and not s.get("is_importing")
            }

        batch, total = 3000, 15000
        served = set()
        receipts, overlap = [], []
        previous, last_new = set(), set()
        for start in range(0, total, batch):
            rows = []
            for i in range(batch):
                key = start + i
                row = {"id": key, "vec": [float(key % 7)] * 8, "body": f"apple pear fruit word{key}"}
                for n in range(3):
                    row[f"feature{n}"] = [((i * 13 + v * 11 + n) % 997) / 997 for v in range(64)]
                rows.append(row)
            assert client.insert(name, rows, timeout=45)["insert_count"] == batch
            if start == 0:
                search(batch)
            # AckSyncUp waits for persistence. Do not wait for index publication or view refresh.
            response = handler._stub.Flush(Prepare.flush_param([name]), timeout=30)
            check_status(response.status)
            # The RPC returns the cumulative flushed set. Compaction can retire
            # IDs, so only count a previous segment still present at the next seal.
            current = set(response.flush_coll_segIDs[name].data)
            fresh = current - previous
            receipts.append(sorted(fresh))
            assert fresh, f"no new flushed segment for batch {start // batch}, receipts={receipts}"
            # A Mix can retire a previously served ID between Flush and this
            # poll. Exclude every observed ID and recheck DC after the poll.
            served.update(serving_ids())
            pending = (last_new & current) - served
            if pending:
                pending.intersection_update(active_segments())
                if pending:
                    overlap.append(sorted(pending))
            previous, last_new = current, fresh

        deadline = time.monotonic() + 90
        aligned = None
        while True:
            active = active_segments()
            serving = serving_ids()
            ready = sum(count for count, _ in active.values()) == total and all(flag for _, flag in active.values())
            # Require the same complete set twice, even if a Mix replaces the flushed parents.
            if ready and active.keys() == serving:
                if aligned == active:
                    break
                aligned = active
            else:
                aligned = None
            assert time.monotonic() < deadline, (
                f"receipts={receipts}, pending_at_next_flush={overlap}, "
                f"dc_ready={ready}, DataCoord={active}, QueryView={serving}"
            )
            time.sleep(1)
        result = client.query(
            name, filter="id >= 0", output_fields=["id", "body"], limit=total + 1, ignore_growing=True
        )
        assert sorted(row["id"] for row in result) == list(range(total))
        assert all(row["body"] == f"apple pear fruit word{row['id']}" for row in result)
        search(total)
        last = total - 1
        hits = client.search(name, data=[f"word{last}"], anns_field="sparse", limit=1, timeout=15)[0]
        assert [hit["id"] for hit in hits] == [last]
        if not overlap:
            pytest.skip(f"#57568 refresh overlap not observed at the next Flush, receipts={receipts}")
