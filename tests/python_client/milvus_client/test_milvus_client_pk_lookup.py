"""End-to-end PK semantics across writes, sealing, index changes and schema evolution."""

import json
import random

import pytest
from base.client_v2_base import TestMilvusClientV2Base
from common.common_type import CaseLabel
from common.compaction_utils import management_get
from common.pk_lookup_oracle import (
    assert_filtered_search,
    assert_rows,
    assert_version,
    assert_visible,
    create_pk_collection,
    make_row,
    pk_value,
    reload_collection,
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


def _query_window():
    # This fixture creates a regular collection without large_topk. Read the
    # Proxy's local overrides. The projected view omits unset ParamItem defaults.
    config = management_get("/api/v1/_cluster/configs", {}, timeout=10)
    key = "quotaandlimits.limits.maxqueryresultwindow"
    if not isinstance(config, dict) or not config or "error" in config:
        raise ValueError("Proxy configuration unavailable")
    value = config.get(key.replace(".", ""), config.get(key, 16384))
    window = int(str(value).split("[", 1)[0])
    assert window > 0
    return window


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
        client.insert(name, rows[1:])
        assert_visible(client, name, rows, missing)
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
    @pytest.mark.parametrize("size", [1023, 1024, 1025])
    def test_pk_lookup_threshold(self, dtype, size):
        """Verify identical logical behavior around the default index threshold."""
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
        """User PK index creation and removal must preserve rows and public index metadata."""
        client = self._client()
        name = create_pk_collection(self, client, dtype)
        rows = _scrambled(dtype, 4096)
        client.insert(name, rows)
        client.flush(name)
        for stage in ("baseline", "create", "drop"):
            if stage != "baseline":
                client.release_collection(name)
                if stage == "create":
                    params = client.prepare_index_params()
                    params.add_index("id", index_type=kind, index_name="user_pk")
                    client.create_index(name, params)
                else:
                    client.drop_index(name, "user_pk")
                client.load_collection(name)
            expected = {"vector", "user_pk"} if stage == "create" else {"vector"}
            assert set(client.list_indexes(name)) == expected
            if stage == "create":
                index = client.describe_index(name, "user_pk")
                assert (index["field_name"], index["index_type"], index["state"]) == ("id", kind, "Finished")
            assert_visible(client, name, rows, [pk_value(dtype, 4096)])

    @pytest.mark.tags(CaseLabel.L1)
    @pytest.mark.parametrize("dtype", PK_TYPES)
    def test_pk_lookup_batch_delete_reinsert(self, dtype):
        """Repeated mixed hit/miss deletes followed by partial reinsertion expose only new versions."""
        client = self._client()
        name = create_pk_collection(self, client, dtype)
        rows = _scrambled(dtype, 4096)
        client.insert(name, rows)
        client.flush(name)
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
                assert_version(client, name, make_row(dtype, i), visible=False)

    @pytest.mark.tags(CaseLabel.L2)
    @pytest.mark.parametrize("dtype", PK_TYPES)
    def test_pk_lookup_large_iterator(self, dtype):
        """Verify a bounded query and stream all 100k PKs across the result-window boundary."""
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
        window = _query_window()
        keys = sorted(expected)
        # Exercise offset + limit without a large response even when W > 100k.
        result = client.query(name, filter="", offset=window - 1, limit=1, output_fields=["id"])
        assert [row["id"] for row in result] == keys[window - 1 : window]
        with pytest.raises(MilvusException, match="max query result window"):
            client.query(name, filter="", offset=window, limit=1, output_fields=["id"])
        _check_iterator(client, name, expected, min(window, 2048))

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
        for part in range(2):
            partition = f"p{part}"
            client.create_partition(name, partition)
            client.insert(name, rows[part::2], partition_name=partition)
        client.flush(name)
        reload_collection(client, name)
        client.delete(name, ids=[pk_value(dtype, 4096)])
        assert_visible(client, name, rows)
        if distribution == "random":
            random.Random(56178).shuffle(rows)
        ids = [r["id"] for r in rows]
        for start in (0, 2048):
            for offset in range(start, start + 2048, 512):
                client.delete(name, ids=ids[offset : offset + 512])
            client.flush(name)
            reload_collection(client, name)
            assert_visible(client, name, rows[start + 2048 :], ids[: start + 2048])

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
        assert_visible(client, name, expected, affected=[fresh["id"], changed["id"]])
        assert_version(client, name, rows[1], visible=False)
        client.flush(name)
        reload_collection(client, name)
        assert_visible(client, name, expected, affected=[fresh["id"], changed["id"]])
        assert_version(client, name, rows[1], visible=False)
