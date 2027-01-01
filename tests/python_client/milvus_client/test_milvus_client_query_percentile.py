"""QueryView percentile E2E checks for Milvus #56354.

The ordinary suite expects the default output limit and 1024 buckets. To exercise
the same queries with a smaller limit, run TestPercentileConfiguration on a
dedicated server with quotaAndLimits.limits.maxOutputSize=32768 and
common.percentile.defaultBuckets=4. Set MILVUS_PERCENTILE_SMALL_LIMIT=1 and
MILVUS_PERCENTILE_FOUR_BUCKETS=1 in the test environment to assert those settings.
Only test_missing_queryview needs a Proxy without a view client and
MILVUS_PERCENTILE_NO_QUERYVIEW=1.
"""

import math
import os
import random
import time
from bisect import bisect_left, bisect_right
from collections import Counter, defaultdict
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from datetime import UTC, datetime, timedelta
from fractions import Fraction
from threading import Event

import grpc
import numpy as np
import pytest
import requests
from base.client_v2_base import TestMilvusClientV2Base
from common import common_func as cf
from common import common_type as ct
from common.common_type import CaseLabel, CheckTasks
from common.compaction_utils import reload_compaction_outputs
from pymilvus import DataType, MilvusException, mkts_from_unixtime
from pymilvus.client.prepare import Prepare
from pymilvus.grpc_gen import common_pb2

FUNCTIONS = ("percentile_cont", "percentile_disc", "approx_percentile")
COUNTS = ["count(*)", "count(x)"]
EPOCH = datetime(1970, 1, 1, tzinfo=UTC)
STATES = pytest.mark.parametrize("sealed", [False, True], ids=["growing", "sealed"])


def percentiles(field="x", ps=("0.5",)):
    return [f"{fn}({field},{p})" for p in ps for fn in FUNCTIONS]


P50 = percentiles()
STATS = [*COUNTS, "sum(x)", *P50]


def row(pk, x, service="A", region=0, y=None, **extra):
    return dict(id=pk, vector=[0.125] * 8, service=service, region=region, x=x, y=y, **extra)


def batch(values, start=1, service="A"):
    return [row(i, x, service) for i, x in enumerate(values, start)]


def micros(value, timezone=None):
    if value is None:
        return None
    instant = datetime.fromisoformat(value)
    assert instant.tzinfo is not None, value
    if timezone:
        assert instant.utcoffset() == timedelta(hours={"UTC": 0, "Asia/Shanghai": 8}[timezone]), value
    return (instant - EPOCH) // timedelta(microseconds=1)


def continuous(values, p, timestamp):
    h = p * (len(values) - 1)
    i = math.floor(h)
    # Keep integer endpoints exact, including differences that exceed Int64.
    left, right = Fraction(values[i]), Fraction(values[math.ceil(h)])
    value = left + (right - left) * Fraction(h - i)
    return math.floor(value + Fraction(1, 2)) if timestamp else float(value)


def check_estimate(values, actual, p, buckets, segment_counts=None):
    """Check the distance from the target rank to the estimate's full run of duplicates."""
    n = len(values)
    k = max(1, math.ceil(p * n))
    lo, hi = bisect_left(values, actual) + 1, bisect_right(values, actual)
    assert lo <= hi and values[lo - 1] == actual, (actual, n, "unobserved estimate")
    if p in (0, 1):
        assert actual == values[k - 1]
        return
    # Each nonempty segment contributes ceil(size / buckets) - 1 ranks.
    # Treating an unknown layout as one segment gives the general error < n / buckets.
    if segment_counts is None:
        segment_counts = [n]
    assert sum(segment_counts) == n, (segment_counts, n)
    delta = sum((size - 1) // buckets for size in segment_counts)
    error = max(0, k - hi)
    assert lo <= k and error <= delta, (actual, n, k, (lo, hi), error, delta, buckets, segment_counts)


def check_groups(
    result,
    rows,
    fields,
    groups=(),
    *,
    ordered_keys=None,
    timezone="UTC",
    default_buckets=1024,
    segment_by_pk=None,
):
    """Build the expected population from the fixture, before removing column-specific NULLs."""

    def key(r, tz=None):
        return tuple(micros(r[g], tz) if g == "ts_key" else r[g] for g in groups)

    populations = defaultdict(list)
    if not groups:
        populations[()] = []
    for r in rows:
        populations[key(r)].append(r)
    keys = [key(r, timezone) for r in result]
    if ordered_keys is None:
        assert Counter(keys) == Counter(populations.keys())
    else:
        assert keys == ordered_keys
    expressions = {}
    overrides = {}
    for expr in fields:
        fn, args = expr.lower().replace(" ", "").removesuffix(")").split("(")
        field, *params = args.split(",")
        expressions[expr] = (fn, field, params)
        if len(params) == 2:
            overrides[field] = int(params[1])

    for group, actual in zip(keys, result, strict=True):
        assert set(actual) == set(groups).union(fields), (group, actual)
        members = populations[group]
        columns = {}
        for expr, (fn, field, params) in expressions.items():
            v = actual[expr]
            if field == "*":
                assert v == len(members)
                continue
            timestamp = field == "ts"
            if field not in columns:
                columns[field] = sorted(
                    micros(r[field]) if timestamp else r[field] for r in members if r[field] is not None
                )
            values = columns[field]
            if timestamp and fn != "count":
                v = micros(v, timezone)
            if fn == "count":
                expected = len(values)
            elif not values:
                expected = None
            elif fn == "approx_percentile":
                assert v is not None, (group, expr)
                counts = None
                if segment_by_pk is not None:
                    counts = Counter(segment_by_pk[r["id"]] for r in members if r[field] is not None).values()
                check_estimate(values, v, float(params[0]), overrides.get(field, default_buckets), counts)
                continue
            elif fn == "percentile_disc":
                expected = values[max(1, math.ceil(float(params[0]) * len(values))) - 1]
            elif fn == "percentile_cont":
                p = float(params[0])
                expected = continuous(values, p, timestamp)
                if not timestamp:
                    # Require exact conversion of observed samples and integer medians.
                    exact = (p * (len(values) - 1)).is_integer() or (p == 0.5 and isinstance(values[0], int))
                    assert v is not None and math.isfinite(v), (group, expr, v, expected)
                    if exact:
                        # Subtraction can round a REST integer above 2**53 to the expected Double.
                        assert v == expected, (group, expr, v, expected)
                    else:
                        assert abs(v - expected) <= math.ulp(expected), (group, expr, v, expected)
                    continue
            else:
                expected = {"sum": sum, "avg": lambda xs: sum(xs) / len(xs), "min": min, "max": max}[fn](values)
            assert v == expected, (group, expr, v, expected)


class _PercentileBase(TestMilvusClientV2Base):
    def _create(
        self,
        *,
        dtype=DataType.INT64,
        shards=1,
        index_region=False,
        properties=None,
        extra=(),
        dynamic=False,
        shared=False,
    ):
        client = self._client()
        name = cf.gen_unique_str("percentile")
        schema = self.create_schema(client, auto_id=False, enable_dynamic_field=dynamic)[0]
        schema.add_field("id", DataType.INT64, is_primary=True)
        schema.add_field("vector", DataType.FLOAT_VECTOR, dim=8)
        schema.add_field("service", DataType.VARCHAR, max_length=64)
        schema.add_field("region", DataType.INT16, nullable=True)
        schema.add_field("x", dtype, nullable=True)
        schema.add_field("y", DataType.DOUBLE, nullable=True)
        for field, kind, options in extra:
            schema.add_field(field, kind, **options)
        indexes = self.prepare_index_params(client)[0]
        indexes.add_index("vector", index_name="vector", index_type="FLAT", metric_type="L2")
        if index_region:
            indexes.add_index("region", index_type="INVERTED")
        self.create_collection(
            client,
            name,
            schema=schema,
            index_params=indexes,
            shards_num=shards,
            properties={"collection.autocompaction.enabled": "false", **(properties or {})},
            force_teardown=not shared,
        )
        return client, name

    def _seal(self, client, name, *, index_region=False):
        self.flush(client, name)
        assert self.wait_for_index_ready(client, name, "vector", timeout=180)
        if index_region:
            assert self.wait_for_index_ready(client, name, "region", timeout=180)
        self.release_collection(client, name)
        self.load_collection(client, name)

    def _raw(self, client, name, rows, *, where="", chunk_size=2048, **kwargs):
        # Disjoint ranges include deleted keys and extend past the highest live key.
        fields = ["id", "service", "region", "x", "y"]
        if rows:
            fields.extend(f for f in ("tag", "ts", "ts_key", "ttl") if f in rows[0])

        def project(r):
            return {f: micros(r[f]) if f in ("ts", "ts_key", "ttl") else r[f] for f in fields}

        expected = {r["id"]: project(r) for r in rows}
        assert len(expected) == len(rows)
        actual = []
        end = max(expected, default=0)
        for start in range(0, end + 1, chunk_size):
            expr = f"id >= {start}"
            if start + chunk_size <= end:
                expr += f" and id < {start + chunk_size}"
            if where:
                expr += f" and ({where})"
            actual.extend(client.query(name, filter=expr, output_fields=fields, consistency_level="Strong", **kwargs))
        assert Counter(r["id"] for r in actual) == Counter(expected.keys())
        for r in actual:
            assert project(r) == expected[r["id"]]

    @contextmanager
    def _population(self, rows, sealed, **kwargs):
        """Bracket reads of a single batch on one shard and verify its segment count."""
        client, name = self._create(**kwargs)
        self.insert(client, name, rows)
        if sealed:
            self._seal(client, name, index_region=kwargs.get("index_region", False))
            self._layout(client, name, [len(rows)])
        self._raw(client, name, rows)
        self._raw(client, name, rows if sealed else [], ignore_growing=True)
        yield client, name
        self._raw(client, name, rows if sealed else [], ignore_growing=True)
        self._raw(client, name, rows)
        if not sealed:
            self._verify_growing_batch(client, name, len(rows))

    def _verify_growing_batch(self, client, name, size):
        # QueryView only lists sealed segments. With auto-compaction disabled,
        # flush after the growing reads to verify the batch stayed whole.
        self.flush(client, name)
        segments = client.list_persistent_segments(name)
        assert [s.num_rows for s in segments] == [size], segments

    def _check(
        self,
        client,
        name,
        rows,
        fields=P50,
        groups=(),
        *,
        where="",
        ordered_keys=None,
        default_buckets=1024,
        segment_by_pk=None,
        **kwargs,
    ):
        result = self.query(
            client,
            name,
            filter=where,
            output_fields=[*groups, *fields],
            consistency_level="Strong",
            group_by_fields=list(groups),
            **kwargs,
        )[0]
        check_groups(
            result,
            rows,
            fields,
            groups,
            ordered_keys=ordered_keys,
            timezone=kwargs.get("timezone", "UTC"),
            default_buckets=default_buckets,
            segment_by_pk=segment_by_pk,
        )
        return result

    def _wire(self, client, name, field, dtype):
        fields = percentiles(field)
        req = Prepare.query_request(
            name,
            "",
            ["service", *fields],
            [],
            group_by_fields=["service"],
            use_default_consistency=False,
            consistency_level=0,
        )
        response = client._get_connection()._stub.Query(req, timeout=30)
        assert response.status.code == 0, response.status
        columns = {col.field_name: col for col in response.fields_data}
        assert len(columns) == len(response.fields_data) == 4
        services = list(columns["service"].scalars.string_data.data)
        assert "null" in services and len(services) > 1
        for expr in fields:
            col = columns[expr]
            expected = DataType.DOUBLE if expr == fields[0] and dtype != DataType.TIMESTAMPTZ else dtype
            assert col.type == expected, (expr, col)
            assert list(col.valid_data) == [s != "null" for s in services], (expr, col)

    @staticmethod
    def _layout(client, name, sizes):
        segments = client.list_loaded_segments(name)
        assert sorted(s.num_rows for s in segments) == sorted(sizes), segments
        assert len({s.segment_id for s in segments}) == len(sizes), segments


class TestPercentileQuery(_PercentileBase):
    @pytest.mark.tags(CaseLabel.L0)
    @STATES
    def test_global_percentiles(self, sealed):
        """01. Global aggregation needs neither a group key nor a limit."""
        rows = batch([40, 10, 30, 20])
        fields = percentiles(ps=("0", "0.5", "1"))
        with self._population(rows, sealed) as (client, name):
            combined = self._check(client, name, rows, fields)[0]
            for expr in fields:
                assert self._check(client, name, rows, [expr])[0][expr] == combined[expr]

    @pytest.mark.tags(CaseLabel.L0)
    @STATES
    def test_nullable_groups(self, sealed):
        """02. Filter before grouping, retain the all-NULL group."""
        rows = batch([10, 20, 30, 40, None]) + batch([7, None], 6, "B") + batch([None, None], 8, "C")
        with self._population([*rows, row(10, 999, "D")], sealed) as (client, name):
            self._check(client, name, rows, [*COUNTS, *P50], ["service"], where='service != "D"')

    @pytest.mark.tags(CaseLabel.L1)
    @STATES
    @pytest.mark.parametrize(
        "dtype",
        [DataType.INT8, DataType.INT16, DataType.INT32, DataType.INT64, DataType.FLOAT, DataType.DOUBLE],
        ids=lambda t: t.name,
    )
    def test_result_types(self, sealed, dtype):
        """03. Verify wire widths and validity in addition to SDK values."""
        if dtype in (DataType.FLOAT, DataType.DOUBLE):
            cast = np.float32 if dtype == DataType.FLOAT else float
            limit = float(np.finfo(cast).max)
            values = [-limit, float(cast(-0.7)), 0.0, float(cast(1.1)), limit]
        else:
            limit = 1 << (int(dtype.name[3:]) - 1)
            values = [-limit, -3, 0, 2, limit - 1]
        rows = batch(values) + batch([values[1], None, values[3]], 6, "even") + [row(9, None, "null")]
        with self._population(rows, sealed, dtype=dtype) as (client, name):
            for expr in P50:
                self._check(client, name, rows, [expr])
            self._check(client, name, rows, percentiles(ps=("0", "0.5", "1")), ["service"])
            self._wire(client, name, "x", dtype)

    @pytest.mark.tags(CaseLabel.L1)
    @STATES
    def test_projection_order(self, sealed):
        """04. Independent null masks, shared ranks and ordinary aggregates."""
        rows = [
            row(i, x, "AB"[i % 2], y=y)
            for i, (x, y) in enumerate(
                [(2, None), (8, 1.25), (None, 0.5), (4, None), (6, 9.0), (None, -1.0), (-2, 3.5)]
            )
        ]
        fields = [*COUNTS, "sum(x)", "avg(x)", "min(x)", "max(x)"]
        for field in ("x", "y"):
            fields.extend(percentiles(field, ("0.25", "0.5", "0.95")))
        with self._population(rows, sealed) as (client, name):
            for projection in [fields, fields[::-1], *([expr] for expr in fields[6:])]:
                self._check(client, name, rows, projection, ["service"])

            # One bucket puts both of A's exact medians (2 and 3.5) inside
            # their intervals, so the same rescan must recover both fields.
            x50, y50 = "approx_percentile(x,.5,1)", "approx_percentile(y,.5,1)"
            rescan = [*P50[:2], x50, *percentiles("y")[:2], y50]
            for projection in (rescan, rescan[::-1]):
                result = self._check(client, name, rows, projection, ["service"])
                a = next(r for r in result if r["service"] == "A")
                assert (a[x50], a[y50]) == (-2, 0.5)

    @pytest.mark.tags(CaseLabel.L1)
    @pytest.mark.parametrize(("sealed", "indexed"), [(False, False), (True, False), (True, True)])
    def test_filter_population(self, sealed, indexed):
        """05. Excluded outliers cannot affect endpoints or rank selection."""
        # Exceed the default 1024-row index build threshold in a single segment.
        pattern = [(-999, -1), (5, 0), (None, 1), (17, 2), (999, None), (6, 5), (80, 8), (2000, 9)]
        rows = [row(i, x, region=r) for i, (x, r) in enumerate(pattern * 256)]
        where = "(region >= 0 and region < 3) or region in [5, 8]"
        selected = [r for r in rows if r["region"] in (0, 1, 2, 5, 8)]
        with self._population(rows, sealed, index_region=indexed) as (client, name):
            if indexed:
                index = client.describe_index(name, "region")
                assert index["index_type"] == "INVERTED" and index["indexed_rows"] == len(rows), index
            self._raw(client, name, selected, where=where)
            self._check(client, name, selected, [*COUNTS, *percentiles(ps=("0", ".5", "1"))], where=where)
            # All 1024 valid samples fit in the default summary. Force a filtered rescan for the exact medians.
            coarse = "approx_percentile(x,.5,1)"
            result = self._check(client, name, selected, [*COUNTS, *P50[:2], coarse], where=where)[0]
            assert result[coarse] == 5

    @pytest.mark.tags(CaseLabel.L1)
    @STATES
    def test_composite_keys(self, sealed):
        """06. Distinguish NULL from zero and tuples with identical concatenations."""
        keys = [("", None, ""), ("", 0, ""), ("東京", -1, "雪")] + [("ab", 0, "c"), ("a", 0, "bc")] * 3
        rows = [row(i, i * 10, s, region, tag=tag) for i, (s, region, tag) in enumerate(keys)]
        with self._population(rows, sealed, extra=[("tag", DataType.VARCHAR, {"max_length": 32})]) as (client, name):
            for groups in [["region"], ["service", "region"], ["service", "tag"]]:
                self._check(client, name, rows, STATS, groups)
            # Both keys concatenate to "abc". The rescan must recover distinct interior medians, 50 and 60.
            coarse = "approx_percentile(x,.5,1)"
            result = self._check(client, name, rows, [*P50[:2], coarse], ["service", "tag"])
            estimates = {(r["service"], r["tag"]): r[coarse] for r in result}
            assert (estimates["ab", "c"], estimates["a", "bc"]) == (30, 40)

    @pytest.mark.tags(CaseLabel.L1)
    def test_ordered_pages(self):
        """07. Merge groups before sorting and applying the page boundaries."""
        client, name = self._create()
        keys = [(s, r) for s in ("A", "B", "C") for r in (-1, 0, None)]
        first = [row(i, 10 * i, s, r) for i, (s, r) in enumerate(keys)]
        last = [row(i + 10, 10 * i + 6, s, r) for i, (s, r) in enumerate(keys)]
        self.insert(client, name, first)
        self._seal(client, name)
        self.insert(client, name, last[::-1])
        rows = first + last
        self._raw(client, name, rows)
        self._raw(client, name, first, ignore_growing=True)
        for order, services, regions in [
            (["service:asc", "region:desc"], "ABC", [None, 0, -1]),
            (["service:desc", "region:asc"], "CBA", [-1, 0, None]),
            (["service:asc"], "ABC", [-1, 0, None]),
        ]:
            ordered = [(s, r) for s in services for r in regions]
            for offset in [0, 4, 8, 9, 10]:
                self._check(
                    client,
                    name,
                    rows,
                    STATS,
                    ["service", "region"],
                    order_by_fields=order,
                    ordered_keys=ordered[offset : offset + 4],
                    offset=offset,
                    limit=4,
                )
        self._raw(client, name, first, ignore_growing=True)

    @pytest.mark.tags(CaseLabel.L1)
    def test_partitions_and_shards(self):
        """08. Uneven contributions from named partitions, including an outlier."""
        client, name = self._create(shards=2)
        parts = {"east": batch(list(range(1, 81))), "west": batch([900] * 11 + [99999], 81) + [row(93, 4, "B")]}
        for part, rows in parts.items():
            self.create_partition(client, name, part)
            self.insert(client, name, rows, partition_name=part)
        self._seal(client, name)
        segments = client.list_persistent_segments(name)
        assert len({s.insert_channel for s in segments if s.insert_channel and s.num_rows}) == 2, segments
        for selected in [["east"], ["west"], ["east", "west"]]:
            rows = [r for part in selected for r in parts[part]]
            self._raw(client, name, rows, partition_names=selected)
            self._check(client, name, rows, STATS, ["service"], partition_names=selected)
            filtered = [r for r in rows if 65 <= r["x"] < 1000]
            self._check(
                client,
                name,
                filtered,
                STATS,
                ["service"],
                partition_names=selected,
                where="65 <= x < 1000",
            )

    @pytest.mark.tags(CaseLabel.L1)
    def test_mixed_handoff(self):
        """09, 35. Four buckets, duplicate boundary, one segment per batch after reload."""
        client, name = self._create()
        first = batch([10, 20, 25, 25, 50, 60, 70, 80])
        last = batch([15, 25, 35, 45, 55, 65, 75, 85], 9)
        full = first + last
        self.insert(client, name, first)
        self._seal(client, name)
        self._layout(client, name, [8])
        self.insert(client, name, last)
        approx = "approx_percentile(x,0.5,4)"
        for sealed in (False, True):
            if sealed:
                self._seal(client, name)
                self._layout(client, name, [8, 8])
            for ignore in (True, False):
                expected = first if ignore and not sealed else full
                self._raw(client, name, expected, ignore_growing=ignore)
                result = self._check(
                    client,
                    name,
                    expected,
                    [*STATS[:-1], approx],
                    ["service"],
                    ignore_growing=ignore,
                )
                # The full population has 25 at ranks 4..6, two ranks below P50.
                assert result[0][approx] == 25
                self._raw(client, name, expected, ignore_growing=ignore)
            self._raw(client, name, full if sealed else first, ignore_growing=True)


class TestPercentileLifecycle(_PercentileBase):
    def _checkpoint(self, client, name, live, *, segment_by_pk=None):
        rows = list(live.values())
        self._raw(client, name, rows)
        selected = [r for r in rows if r["x"] is not None and r["x"] >= 30]
        for groups in ([], ["service"]):
            self._check(client, name, rows, STATS, groups, segment_by_pk=segment_by_pk)
            self._check(client, name, selected, STATS, groups, where="x >= 30", segment_by_pk=segment_by_pk)

    @pytest.mark.tags(CaseLabel.L1)
    def test_mutations(self):
        """10. Compare each acknowledged state with its own independent PK map."""
        client, name = self._create()
        live = {i: row(i, 10 * i, "A" if i < 3 else "B", y=i + 0.25) for i in range(1, 5)}
        self.insert(client, name, list(live.values()))
        self._checkpoint(client, name, live)
        self._seal(client, name)
        self._checkpoint(client, name, live)
        moved = row(2, 90, "B", y=2.25)
        for _ in range(2):
            self.upsert(client, name, [moved])
            live[2] = moved
            self._checkpoint(client, name, live)
        client.delete(name, ids=[3])
        deleted = live.pop(3)
        self._checkpoint(client, name, live)
        self._seal(client, name)
        self._checkpoint(client, name, live)
        added = batch([50, 60], 5)
        self.insert(client, name, added)
        live.update({r["id"]: r for r in added})
        self._checkpoint(client, name, live)
        self.upsert(client, name, [deleted])
        live[3] = deleted
        self._checkpoint(client, name, live)
        for value in (None, 40):
            client.upsert(name, [{"id": 4, "x": value}], partial_update=True)
            live[4] = {**live[4], "x": value}
            self._checkpoint(client, name, live)
        for service in ("B", "B", "A"):
            client.delete(name, filter=f'service == "{service}"')
            live = {pk: r for pk, r in live.items() if r["service"] != service}
            self._checkpoint(client, name, live)

    @pytest.mark.tags(CaseLabel.L1)
    def test_compaction(self):
        """11. Catch stale versions on a warm read and after loading the verified merge output."""
        client, name = self._create()
        batches = []
        for start in range(0, 9600, 3200):
            rows = [row(i, i, "AB"[i % 2]) for i in range(start, start + 3200)]
            self.insert(client, name, rows)
            self.flush(client, name)
            batches.append(rows)
        updates = [row(4799, -1, "A"), row(4800, 10000, "B")]
        self.upsert(client, name, updates)
        batches.append(updates)
        # Each flush produces one segment. An upsert moves the live PK to the last batch.
        live = {r["id"]: r for rows in batches for r in rows}
        segment_by_pk = {r["id"]: i for i, rows in enumerate(batches) for r in rows}
        sizes = [len(rows) for rows in batches]
        removed = [0, 1, 3199, 3200, 4801]
        client.delete(name, ids=removed)
        for pk in removed:
            del live[pk]
        self._seal(client, name)
        self._layout(client, name, sizes)
        self._checkpoint(client, name, live, segment_by_pk=segment_by_pk)

        # Auto-compaction is disabled. Distribute the flushed upsert and delete
        # tombstones before waiting for a stable set of eligible L1 merge inputs.
        l0_id = self.compact(client, name, is_l0=True)[0]
        self.wait_for_compaction_ready(client, l0_id, timeout=180)
        before = self.wait_for_compaction_eligible_segments(
            client, name, minimum_segment_count=3, timeout=180, index_name="vector"
        )
        sources = {s.segment_id for s in before}
        self._layout(client, name, sizes)
        self._checkpoint(client, name, live, segment_by_pk=segment_by_pk)
        compaction_id = self.compact(client, name)[0]
        self._checkpoint(client, name, live)
        self.wait_for_compaction_ready(client, compaction_id, timeout=180)
        plans = client.get_compaction_plans(compaction_id).plans
        assert any(len(set(p.sources)) >= 2 for p in plans), plans
        retired = {s for plan in plans for s in plan.sources}
        targets = {target for plan in plans for target in plan.targets}
        assert retired <= sources and targets.isdisjoint(sources), (plans, sources)
        active = (sources - retired) | targets
        segments = client.list_persistent_segments(name)
        assert {s.segment_id for s in segments if s.level_name != "L0"} == active, (segments, plans)
        self._checkpoint(client, name, live)
        reload_compaction_outputs(client, name, active, retired)
        self._checkpoint(client, name, live)

    @pytest.mark.tags(CaseLabel.L2)
    def test_empty_populations(self):
        """13. Distinguish zero groups, zero rows and a group with zero valid values."""
        client, name = self._create()
        rows = batch([None, None]) + batch([7, None], 3, "B")
        for stage in ("empty", "filtered", "all_null", "singleton", "deleted"):
            if stage == "filtered":
                self.insert(client, name, rows)
            if stage == "deleted":
                client.delete(name, filter="id >= 0")
            where = {"filtered": "id < 0", "all_null": 'service == "A"', "singleton": 'service == "B"'}.get(stage, "")
            expected = {"all_null": rows[:2], "singleton": rows[2:]}.get(stage, [])
            self._raw(client, name, expected, where=where)
            for groups in ([], ["service"]):
                for counts in ([], COUNTS):
                    self._check(
                        client, name, expected, [*counts, *percentiles(ps=("0", ".5", "1"))], groups, where=where
                    )

    @pytest.mark.tags(CaseLabel.L2)
    @pytest.mark.parametrize("entity", [True, False], ids=["entity", "collection"])
    def test_expiry(self, entity):
        """21. Bracket the aggregate reads with stable key sets on either side of expiry."""
        # Allow about 15 seconds for each checkpoint, including both raw reads.
        ttl = 15 if entity else 30
        if entity:
            client, name = self._create(
                properties={"ttl_field": "ttl", "timezone": "UTC"},
                extra=[("ttl", DataType.TIMESTAMPTZ, {"nullable": True})],
            )
        else:
            client, name = self._create(properties={"collection.ttl.seconds": ttl})
        transient = [row(1, 9999), row(2, -1, "gone")]
        kept = [row(3, 10), row(4, 30)]
        started = time.monotonic()

        def visible_ids():
            rows = client.query(name, filter="id >= 0", output_fields=["id"], consistency_level="Strong")
            return sorted(r["id"] for r in rows)

        if entity:
            now = datetime.now(UTC)
            expires = (now + timedelta(seconds=ttl)).isoformat()
            for r in transient:
                r["ttl"] = expires
            kept[0]["ttl"] = None
            kept[1]["ttl"] = (now + timedelta(days=1)).isoformat()
            self.insert(client, name, [*transient, *kept, row(5, -9999, ttl=(now - timedelta(days=1)).isoformat())])
        else:
            self.insert(client, name, transient)
            # Space the two write timestamps far enough apart to observe only the second batch.
            time.sleep(ttl / 2)
            self.insert(client, name, kept)
        for population in (transient + kept, kept):
            live = {r["id"]: r for r in population}
            expected = sorted(live)
            before = visible_ids()
            if population is kept:
                deadline = started + ttl + 30
                while before != expected and time.monotonic() < deadline:
                    time.sleep(0.2)
                    before = visible_ids()
            elapsed = time.monotonic() - started
            try:
                assert before == expected
                self._checkpoint(client, name, live)
                self._raw(client, name, population)
            except AssertionError as exc:
                after = visible_ids()
                exc.add_note(
                    f"TTL={ttl}s, expected IDs={expected}, before={before} at {elapsed:.2f}s, "
                    f"after={after} at {time.monotonic() - started:.2f}s"
                )
                raise

    @pytest.mark.tags(CaseLabel.L2)
    @pytest.mark.parametrize("shards", [1, 2])
    def test_uneven_segments(self, shards):
        """22. The median of local medians is not the population median."""
        client, name = self._create(shards=shards)
        first = batch([-99999])
        last = batch([70] * 100 + [80, 90, 100], 2) + batch([0, 1, 9], 105, "late")
        self.insert(client, name, first)
        self.flush(client, name)
        self.insert(client, name, last)
        self._seal(client, name)
        segments = client.list_persistent_segments(name)
        assert len({s.insert_channel for s in segments if s.insert_channel and s.num_rows}) == shards, segments
        self._raw(client, name, first + last, ignore_growing=True)
        self._check(client, name, first + last, STATS, ["service"])


class TestPercentileBoundaries(_PercentileBase):
    @pytest.mark.tags(CaseLabel.L2)
    @STATES
    def test_duplicate_runs(self, sealed):
        """14. Preserve multiplicities when a run straddles two batches."""
        rows = batch([1, 1, 1, 2, 2, 8, 8, 8, 99]) + batch([42] * 6, 10, "equal")
        client, name = self._create()
        self.insert(client, name, rows[::2])
        if sealed:
            self.flush(client, name)
        self.insert(client, name, rows[1::2])
        if sealed:
            self._seal(client, name)
            self._layout(client, name, [len(rows[::2]), len(rows[1::2])])
        self._raw(client, name, rows)
        self._raw(client, name, rows if sealed else [], ignore_growing=True)
        fields = [*COUNTS, *percentiles(ps=("0", ".25", ".5", ".75", "1"))]
        self._check(client, name, rows, fields, ["service"])
        self._raw(client, name, rows if sealed else [], ignore_growing=True)

    @pytest.mark.tags(CaseLabel.L2)
    def test_grouped_segment_summaries(self):
        """Merge interleaved values and equal maxima across two segments per group."""
        client, name = self._create()
        first = batch([10, 30]) + batch([1, 7], 3, "B")
        last = batch([20, 40], 5) + batch([5, 7], 7, "B")
        self.insert(client, name, first)
        self.flush(client, name)
        self.insert(client, name, last)
        self._seal(client, name)
        self._layout(client, name, [4, 4])
        rows = first + last
        self._raw(client, name, rows, ignore_growing=True)
        # One bucket per segment can already determine P75. With two buckets
        # every segment contributes one sample per bucket, so P50 is exact too.
        for buckets, expected in [(1, {"A": (10, 30), "B": (1, 7)}), (2, {"A": (20, 30), "B": (5, 7)})]:
            p50, p75 = (f"approx_percentile(x,{p},{buckets})" for p in (".5", ".75"))
            fields = [*P50[:2], p50, p75]
            result = self._check(client, name, rows, fields, ["service"])
            assert {r["service"]: (r[p50], r[p75]) for r in result} == expected

    @pytest.mark.tags(CaseLabel.L2)
    @STATES
    def test_multiple_ranks(self, sealed):
        """15. Overlapping and distant rank intervals, in both projection orders."""
        ps = ("0", "1e-60", ".01", ".25", ".49", ".5", ".51", ".75", ".95", ".99", ".9999999999999999", "1")
        rows = batch(range(1, 102))
        fields = percentiles(ps=ps)
        with self._population(rows, sealed) as (client, name):
            combined = self._check(client, name, rows, fields)[0]
            assert self._check(client, name, rows, fields[::-1])[0] == combined
            for fn in FUNCTIONS:
                sequence = [combined[f"{fn}(x,{p})"] for p in ps]
                assert sequence == sorted(sequence)
            for field in fields:
                assert self._check(client, name, rows, [field])[0][field] == combined[field]

            # P49–P51 share [41, 61], P25 touches it at 41 and P95 needs a separate [81, 101].
            exact = [f"{fn}(x,{p})" for p in (".25", ".49", ".5", ".51", ".95") for fn in FUNCTIONS[:2]]
            coarse = "approx_percentile(x,.5,5)"
            rescan = [*exact, coarse]
            for projection in (rescan, rescan[::-1]):
                result = self._check(client, name, rows, projection)[0]
                assert result[coarse] == 41
                assert [result[f] for f in exact] == [combined[f] for f in exact]

    @pytest.mark.tags(CaseLabel.L2)
    def test_binary64_positions(self):
        """16. Both rank products use binary64, including the jump just above 7."""
        # Interpolate near zero so decimal and binary64 positions differ by more than one ULP.
        rows = batch(range(1, 101)) + batch(range(-24, 2376), 101, "B")
        with self._population(rows, True) as (client, name):
            fields = [f"percentile_disc(x,{p})" for p in ("0.06999999999999999", "0.07", "7e-2")]
            result = self._check(client, name, rows[:100], fields, where='service == "A"')[0]
            assert [result[f] for f in fields] == [7, 8, 8]
            self._check(client, name, rows[100:], ["percentile_cont(x,.01)"], where='service == "B"')

    @pytest.mark.tags(CaseLabel.L2)
    @STATES
    def test_int64_precision(self, sealed):
        """17. Integer inputs cannot be converted to Double before interpolation or sorting."""
        n = 2**53
        rows = (
            batch([-(2**63), 2**63 - 1])
            + batch([n + 1, n + 2], 3, "positive")
            + batch([-n - 2, -n - 1], 5, "negative")
            + [row(7, n + 1, "singleton")]
            + batch([n - 2, n + 1, n + 4], 8, "interior")
        )
        with self._population(rows, sealed) as (client, name):
            self._check(client, name, rows, percentiles(ps=("0", ".5", "1")), ["service"])
            # The rescan must preserve n + 1 until the continuous result is converted to Double.
            coarse = "approx_percentile(x,.5,1)"
            result = self._check(client, name, rows, [*P50[:2], coarse], ["service"])
            interior = next(r for r in result if r["service"] == "interior")
            assert (interior[P50[1]], interior[P50[0]], interior[coarse]) == (n + 1, float(n), n - 2)

    @pytest.mark.tags(CaseLabel.L2)
    @STATES
    def test_floating_point_gaps(self, sealed):
        """18. A large gap in value can be a single step in rank."""
        rows = batch([-5.25, -1e-250, -0.0, 0.0, 1e-250, 0.125, 1e200]) + batch([0.125] * 20 + [1e250], 8, "B")
        with self._population(rows, sealed, dtype=DataType.DOUBLE) as (client, name):
            fields = percentiles(ps=("0", ".25", ".5", ".75", ".99", "1"))
            self._check(client, name, rows, fields, ["service"])

    @pytest.mark.tags(CaseLabel.L2)
    @pytest.mark.parametrize("size", [1023, 1024, 1025, 2049])
    def test_single_segment_rank_bound(self, size):
        """19. Compare strict default-bucket bounds and order independence on three layouts."""
        rows = batch(range(1, size + 1))
        shuffled = rows.copy()
        random.Random(56354).shuffle(shuffled)
        fields = percentiles(ps=("0", ".01", ".5", ".95", "1"))
        results = []
        for order in (rows, rows[::-1], shuffled):
            # Change PK-to-value mapping as well, so that sorting by PK cannot undo the permutation.
            permuted = batch(r["x"] for r in order)
            with self._population(permuted, True) as (client, name):
                results.append(self._check(client, name, permuted, fields)[0])
        assert results[0] == results[1] == results[2]

    @pytest.mark.tags(CaseLabel.L2)
    @STATES
    def test_group_on_target(self, sealed):
        """20. The grouping column can also be the percentile target."""
        rows = [row(i, x, y=7.5) for i, x in enumerate([None, None, 0, -1, -1, 2, 2, 2])]
        with self._population(rows, sealed) as (client, name):
            fields = ["min(x)", "max(x)", *percentiles(ps=(".25", ".5", ".75"))]
            self._check(client, name, rows, fields, ["x"])
            self._check(
                client,
                name,
                rows[:2],
                [*P50, *percentiles("y"), *percentiles("id")],
                where="x is null",
            )

    @pytest.mark.tags(CaseLabel.L2)
    @STATES
    def test_omitted_group_key(self, sealed):
        """30. Projecting away the key must retain repeated aggregate rows."""
        rows = batch([1, 9]) + batch([1, 9], 3, "B") + batch([5, 20], 5, "C")
        with self._population(rows, sealed) as (client, name):
            keyed = self._check(client, name, rows, P50, ["service"])
            projected = self.query(client, name, filter="", output_fields=P50, group_by_fields=["service"])[0]
            assert all(set(r) == set(P50) for r in projected)
            assert Counter(tuple(r[f] for f in P50) for r in projected) == Counter(
                tuple(r[f] for f in P50) for r in keyed
            )


@pytest.mark.xdist_group("percentile_validation")
@pytest.mark.tags(CaseLabel.L2)
class TestPercentileValidation(_PercentileBase):
    @pytest.fixture(scope="class")
    def data(self, request):
        client, name = self._create(
            shared=True,
            dynamic=True,
            extra=[
                ("flag", DataType.BOOL, {}),
                ("doc", DataType.JSON, {}),
                ("items", DataType.ARRAY, {"element_type": DataType.INT64, "max_capacity": 4}),
            ],
        )
        request.addfinalizer(lambda: client.drop_collection(name))
        rows = [row(i, 7, y=float(i), flag=True, doc={"n": 1}, items=[2], dynamic_number=3) for i in range(64)]
        self.insert(client, name, rows)
        self._seal(client, name)
        self._raw(client, name, rows, ignore_growing=True)
        self._check(client, name, rows, STATS)
        return client, name, rows

    def _reject(self, data, fields, reason, code=1100, where="", **kwargs):
        client, name, rows = data
        error, _ = self.query(
            client,
            name,
            filter=where,
            output_fields=fields,
            check_task=CheckTasks.err_res,
            check_items={ct.err_code: code, ct.err_msg: reason},
            **kwargs,
        )
        assert error.code == code, error
        self._check(client, name, rows, P50)

    def test_accepted_spellings(self, data):
        """23. Preserve the spelling of each requested output name."""
        client, name, rows = data
        variants = [
            "PERCENTILE_CONT( y , .5 )",
            "Percentile_disc(y,5e-1)",
            "approx_percentile(y,+0)",
            "APPROX_PERCENTILE(y,1)",
        ]
        canonical = [
            "percentile_cont(y,0.5)",
            "percentile_disc(y,0.5)",
            "approx_percentile(y,0)",
            "approx_percentile(y,1)",
        ]
        a = self._check(client, name, rows, variants)[0]
        b = self._check(client, name, rows, canonical)[0]
        assert [a[f] for f in variants] == [b[f] for f in canonical]

    @pytest.mark.parametrize(
        ("expr", "reason", "code"),
        [
            ("percentile_cont(x)", "requires field and p", 1100),
            ("approx_percentile(x,.5,1,2)", "requires field and p", 1100),
            ("percentile_foo(x,.5)", "unsupported percentile function", 1100),
            ("percentile_disc(x,.5) extra", "invalid percentile expression", 2201),
            ("percentile_disc(x,.5", "invalid percentile expression", 2201),
        ],
    )
    def test_invalid_syntax(self, data, expr, reason, code):
        """24. Syntax errors and percentile-specific arity checks have distinct codes."""
        self._reject(data, [expr], reason, code)

    def test_expression_length(self, data):
        """24. Internal spaces count toward the 1024-byte parser limit."""
        client, name, rows = data
        field = "percentile_cont(x,.5".ljust(1023) + ")"
        self._check(client, name, rows, [field])
        self._reject(data, [field[:-1] + " )"], "percentile expression is too long")

    @pytest.mark.parametrize(
        "p", ["-0.01", "1.0000000000000002", "1e999", "NaN", "+Inf", "-Inf", '"0.5"', "NULL", "y", "[0.5]", "1/2"]
    )
    def test_invalid_probability(self, data, p):
        """25. A valid expression in the same projection must not yield partial success."""
        reason = "finite and between 0 and 1" if p in ("-0.01", "1.0000000000000002", "1e999") else "numeric literal"
        self._reject(data, [P50[0], f"percentile_disc(x,{p})"], reason)

    @pytest.mark.parametrize(
        ("target", "reason"),
        [
            ("missing", "does not exist"),
            ("dynamic_number", "does not exist"),
            *[
                (field, "requires a numeric or Timestamptz schema field")
                for field in ["flag", "service", "doc", "items", "vector"]
            ],
            *[(field, "requires a direct schema field") for field in ['doc["n"]', "items[0]", "x+1", "max(x)"]],
            ("*", "invalid percentile expression"),
        ],
    )
    def test_invalid_target(self, data, target, reason):
        """26. Only direct numeric or timestamp schema columns qualify."""
        self._reject(data, [f"percentile_cont({target},0.5)"], reason, 2201 if target == "*" else 1100)

    def test_sampling(self, data):
        """27. Sampling is valid only when no exact percentile is present."""
        client, name, rows = data
        self._layout(client, name, [len(rows)])
        where = "id >= 0 && random_sample(0.5)"
        for projection in ([P50[0]], [P50[1]], P50):
            self._reject(data, projection, "random_sample is not supported with exact percentile", where=where)
        result = self.query(client, name, filter=where, output_fields=["count(*)", P50[2]])[0]
        assert len(result) == 1
        assert (result[0]["count(*)"], result[0][P50[2]]) == (32, 7)

    @pytest.mark.parametrize(
        ("order", "reason"),
        [
            (P50[0], "ORDER BY field"),
            ("sum(x)", "ORDER BY on aggregate expression"),
            ("x", "can only reference GROUP BY columns"),
            ("service", "ORDER BY requires explicit limit"),
        ],
    )
    def test_invalid_order(self, data, order, reason):
        """28. Only group keys may be ordered, with an explicit limit."""
        options = {} if order == "service" else {"limit": 10}
        self._reject(
            data, ["service", *P50], reason, group_by_fields=["service"], order_by_fields=[f"{order}:asc"], **options
        )

    def test_invalid_group_or_projection(self, data):
        """28. Group and projection validation also applies to percentile queries."""
        self._reject(data, ["vector", *P50], "unsupported data type FloatVector", group_by_fields=["vector"])
        self._reject(data, ["x", *P50], "output field 'x' is not allowed", group_by_fields=["service"])

    def test_query_iterator(self, data):
        """28. Support lazy iterator construction, but no successful first page."""
        client, name, rows = data
        iterator = None
        try:
            with pytest.raises(MilvusException, match="percentile is not supported by Query iterator") as exc:
                iterator = client.query_iterator(name, filter="id >= 0", output_fields=P50, batch_size=2)
                iterator.next()
            assert exc.value.code == 1100
        finally:
            if iterator is not None:
                iterator.close()
        self._check(client, name, rows)

    @pytest.mark.parametrize("buckets", ["0", "-1", "65537", "512.0", '"512"', "y", "1+1"])
    def test_invalid_buckets(self, data, buckets):
        """37. The bucket count is an integer literal in [1, 65536]."""
        self._reject(
            data, [f"approx_percentile(x,.5,{buckets})"], "bucket count must be an integer between 1 and 65536"
        )

    def test_conflicting_buckets(self, data):
        """37. Overrides are exclusive to approximate expressions and consistent per field."""
        for fn in FUNCTIONS[:2]:
            self._reject(data, [f"{fn}(x,.5,4)"], "requires field and p")
        fields = ["approx_percentile(x,.5,1)", "approx_percentile(x,.75,4)"]
        for projection in (fields, fields[::-1]):
            self._reject(data, projection, "same field must use the same bucket count")


class TestPercentileInputs(_PercentileBase):
    @pytest.mark.tags(CaseLabel.L2)
    @pytest.mark.parametrize("dtype", [DataType.FLOAT, DataType.DOUBLE], ids=lambda t: t.name)
    def test_nonfinite_values(self, dtype):
        """29. Check rejection at write time or at aggregation if write validation is disabled."""
        client, name = self._create(dtype=dtype)
        rows = batch([1.0, 2.0, 3.0])
        self.insert(client, name, rows)
        for pk, value in enumerate((float("nan"), float("inf"), -float("inf")), 4):
            try:
                client.insert(name, [row(pk, value)])
            except MilvusException as exc:
                assert exc.code == 1100 and "not a number or infinity" in exc.message, exc
            else:
                for expr in P50:
                    with pytest.raises(MilvusException, match="Non-finite percentile input"):
                        client.query(name, filter="", output_fields=[expr])
                client.delete(name, ids=[pk])
            self._raw(client, name, rows)
            self._check(client, name, rows)

    @pytest.mark.tags(CaseLabel.L1)
    def test_bucket_overrides(self):
        """35, 36. A bucket override affects just one field within one request."""
        rows = [row(i, i, y=float(i)) for i in range(1, 2049)]
        with self._population(rows, True) as (client, name):
            # Three bucket counts give the same P50. P60 distinguishes all four
            # and detects a field override leaking into the next request.
            for buckets, expected in [(1, (1, 1)), (4, (1024, 1024)), (1024, (1024, 1228)), (65536, (1024, 1229))]:
                p50, p60 = (f"approx_percentile(x,{p},{buckets})" for p in ("0.5", "0.6"))
                result = self._check(client, name, rows, [*P50[:2], p50, p60])[0]
                assert (result[p50], result[p60]) == expected
            x50 = "approx_percentile(x,.5,1)"
            y60 = "approx_percentile(y,.6)"
            y75 = "approx_percentile(y,.75,4)"
            for x75 in ("approx_percentile(x,.75)", "approx_percentile(x,.75,1)"):
                fields = [x50, x75, P50[0], y60, y75]
                for projection in (fields, fields[::-1]):
                    result = self._check(client, name, rows, projection)[0]
                    assert (result[x50], result[x75], result[y60], result[y75]) == (1, 1, 1024, 1536)
            fresh = [f"approx_percentile({field},{p})" for field in ("x", "y") for p in (".5", ".6", ".75")]
            result = self._check(client, name, rows, fresh)[0]
            assert [result[f] for f in fresh] == [1024, 1228, 1536] * 2

    @pytest.mark.tags(CaseLabel.L1)
    @STATES
    def test_timestamp_inputs(self, sealed):
        """39. Equal instants share a group even if the input UTC offsets differ."""
        utc, local = "2026-01-01T00:00:00Z", "2026-01-01T08:00:00+08:00"
        before = "1969-12-31T23:59:59.999999Z"
        rows = [
            row(1, 10, ts=utc, ts_key=utc),
            row(2, 20, ts=local, ts_key=local),
            row(3, 30, ts=before, ts_key=utc),
            row(4, 40, ts=None, ts_key=local),
            row(5, 50, "null", ts=None, ts_key=before),
            row(6, 60, "null", ts=None, ts_key=before),
        ]
        extra = [(key, DataType.TIMESTAMPTZ, {"nullable": True}) for key in ("ts", "ts_key")]
        fields = ["min(ts)", "max(ts)", "count(ts)", *percentiles("ts", ("0", ".25", ".5", "1")), *P50]
        with self._population(rows, sealed, extra=extra, properties={"timezone": "UTC"}) as (client, name):
            for timezone in ("UTC", "Asia/Shanghai"):
                for groups in (["service"], ["ts_key"]):
                    self._check(client, name, rows, fields, groups, timezone=timezone)
            self._wire(client, name, "ts", DataType.TIMESTAMPTZ)

    @pytest.mark.tags(CaseLabel.L2)
    def test_timestamp_rounding(self):
        """40. Half-microseconds round toward the later instant on either side of the epoch."""
        rows = []
        for service, offsets in [("positive", [0, 1]), ("negative", [-2, -1]), ("binary", [0, 10])]:
            for us in offsets:
                rows.append(row(len(rows), us, service, ts=(EPOCH + timedelta(microseconds=us)).isoformat()))
        with self._population(rows, True, extra=[("ts", DataType.TIMESTAMPTZ, {})]) as (client, name):
            fields = percentiles("ts", (".15", ".25", ".5"))
            self._check(client, name, rows, fields, ["service"], timezone="UTC")


class TestPercentileRest(_PercentileBase):
    @staticmethod
    def _rest(name, fields, **kwargs):
        params = cf.param_info
        uri = params.param_uri or f"http://{params.param_host}:{params.param_port}"
        headers = {"Accept-Type-Allow-Int64": "true"}
        if params.param_token:
            headers["Authorization"] = f"Bearer {params.param_token}"
        response = requests.post(
            f"{uri.rstrip('/')}/v2/vectordb/entities/query",
            headers=headers,
            json={"collectionName": name, "filter": "", "outputFields": fields, "consistencyLevel": "Strong", **kwargs},
            timeout=30,
        )
        response.raise_for_status()
        return response.json()

    @pytest.mark.tags(CaseLabel.L1)
    def test_rest_parity(self):
        """12. Apply the same reference to REST v2 including ordered pages and errors."""
        rows = batch([40, 10, 30, 20, None]) + batch([7, None], 6, "B") + batch([None, None], 8, "C")
        rows.append(row(10, 2**53 + 1, "D"))
        for r in rows:
            r["region"] = r["id"] % 2
            r["ts"] = (EPOCH + timedelta(microseconds=r["id"])).isoformat() if r["x"] is not None else None
        with self._population(rows, True, extra=[("ts", DataType.TIMESTAMPTZ, {"nullable": True})]) as (_, name):

            def check(population, fields, groups=(), ordered_keys=None, **kwargs):
                body = self._rest(name, [*groups, *fields], groupByFields=list(groups), **kwargs)
                assert body["code"] == 0, body
                check_groups(body["data"], population, fields, groups, ordered_keys=ordered_keys)
                return body["data"]

            check(rows[:4], percentiles(ps=("0", ".5", "1")), filter="id <= 4")
            check(rows[:-1], [*COUNTS, *P50], ["service"], filter='service != "D"')
            for p50, expected in [("approx_percentile(x,.5,1)", 10), ("approx_percentile(x,.5)", 20)]:
                result = check(rows, [*P50[:2], p50, *percentiles("ts")], ["service"])
                assert next(r[p50] for r in result if r["service"] == "A") == expected
            keys = [(s, r) for s in "ABC" for r in (1, 0)] + [("D", 0)]
            for offset in (0, 3, 6, 7):
                check(
                    rows,
                    STATS,
                    ["service", "region"],
                    keys[offset : offset + 3],
                    orderByFields=["service:asc", "region:desc"],
                    limit=3,
                    offset=offset,
                )
            for fields, reason in [
                (["percentile_disc(x,-1)"], "finite and between 0 and 1"),
                (["approx_percentile(x,.5,1)", "approx_percentile(x,.75,4)"], "same bucket count"),
            ]:
                body = self._rest(name, fields)
                assert body["code"] == 1100 and reason in body["message"] and not body.get("data"), body
                check(rows, P50)


class TestPercentileConsistency(_PercentileBase):
    @pytest.mark.tags(CaseLabel.L2)
    @pytest.mark.parametrize("shards", [1, 2])
    def test_overlapping_upsert(self, shards):
        """31 and the visible part of 32. Equal counts cannot rule out a mixed snapshot.

        The client measures RPC overlap. Proving which internal scan observed a write
        or which shards retried requires a server-side barrier and attempt IDs.
        """
        client, name = self._create(shards=shards)
        n = 4 if shards == 1 else 128
        rows = batch(range(10, n * 10 + 1, 10))
        self.insert(client, name, rows)
        self._seal(client, name)
        segments = client.list_persistent_segments(name)
        assert len({s.insert_channel for s in segments if s.insert_channel and s.num_rows}) == shards, segments
        # With default buckets these small groups now resolve in the first scan.
        # A shared one-bucket summary leaves the exact median for the rescan.
        fields = ["count(*)", "sum(x)", *P50[:2], "approx_percentile(x,.5,1)"]
        replacement = row(n // 2, 90 if shards == 1 else 1290)
        updated = [replacement if r["id"] == n // 2 else r for r in rows]

        def snapshot(population):
            values = sorted(r["x"] for r in population)
            # Both snapshots have enough non-maximum samples to cover rank n/2.
            return n, sum(values), continuous(values, 0.5, False), values[n // 2 - 1], values[0]

        old, new = snapshot(rows), snapshot(updated)
        self._check(client, name, rows, fields)
        reading = Event()
        acknowledged = Event()

        def read():
            reads = []
            deadline = time.monotonic() + 30
            while not acknowledged.is_set() and time.monotonic() < deadline:
                start = time.monotonic_ns()
                reading.set()
                result = client.query(
                    name, filter="x >= 10", output_fields=fields, consistency_level="Strong", timeout=30
                )
                end = time.monotonic_ns()
                assert len(result) == 1 and set(result[0]) == set(fields)
                value = tuple(result[0][f] for f in fields)
                assert value in (old, new), (start, end, value, old, new)
                reads.append((start, end, value))
            return reads

        with ThreadPoolExecutor(max_workers=1) as executor:
            pending = executor.submit(read)
            try:
                assert reading.wait(10)
                start = time.monotonic_ns()
                client.upsert(name, [replacement], timeout=30)
                end = time.monotonic_ns()
            finally:
                acknowledged.set()
            reads = pending.result(timeout=35)
        assert any(left < end and right > start for left, right, _ in reads), (reads, start, end)
        # Sequential Strong reads cannot return to the old snapshot after seeing the upsert.
        versions = [value == new for _, _, value in reads]
        assert versions == sorted(versions), reads
        self._check(client, name, updated, fields, where="x >= 10")
        self._raw(client, name, updated)
        self._seal(client, name)
        self._check(client, name, updated, fields, where="x >= 10")

    @pytest.mark.tags(CaseLabel.L2)
    def test_rpc_termination(self):
        """34. Terminal RPCs expose no partial aggregates. The transport cannot identify the scan stage."""
        rows = batch(range(1, 6001))
        fields = [*P50[:2], "approx_percentile(x,.5,1)"]
        with self._population(rows, True) as (client, name):
            self._check(client, name, rows, fields)
            # Hold the request at the visibility barrier independently of query speed.
            request = Prepare.query_request(
                name,
                "",
                fields,
                [],
                use_default_consistency=False,
                consistency_level=common_pb2.Customized,
                guarantee_timestamp=mkts_from_unixtime(time.time() + 15),
            )
            query = client._get_connection()._stub.Query
            try:
                response = query(request, timeout=0.2)
            except grpc.RpcError as exc:
                assert exc.code() == grpc.StatusCode.DEADLINE_EXCEEDED
            else:
                # Proxy may send the terminal status just before the local gRPC timer fires.
                assert response.status.code == 10001 and "context deadline exceeded" in response.status.reason
                assert not response.fields_data
            self._check(client, name, rows, fields)
            request.guarantee_timestamp = mkts_from_unixtime(time.time() + 15)
            future = query.future(request, timeout=5)
            with pytest.raises(grpc.FutureTimeoutError):
                future.result(timeout=0.05)
            assert future.cancel(), "Query completed before cancellation"
            with pytest.raises(grpc.FutureCancelledError):
                future.result()
            self._check(client, name, rows, fields)


@pytest.mark.tags(CaseLabel.L2)
class TestPercentileConfiguration(_PercentileBase):
    @STATES
    def test_intermediate_output_limit(self, sealed):
        """33. Check a large summary and a large candidate set against the expected output limit."""
        small_limit = os.getenv("MILVUS_PERCENTILE_SMALL_LIMIT") == "1"
        rows = batch(range(1, 24001))
        client, name = self._create()
        self.insert(client, name, rows)
        if sealed:
            self._seal(client, name)
            self._layout(client, name, [len(rows)])
        # Keep the raw verification reads below the configured output limit.
        chunk_size = 512 if small_limit else 2048
        self._raw(client, name, rows, chunk_size=chunk_size)
        self._raw(client, name, rows if sealed else [], chunk_size=chunk_size, ignore_growing=True)
        coarse = "approx_percentile(x,.5,1)"
        fine = "approx_percentile(x,.5,65536)"
        estimate = self._check(client, name, rows, [coarse])[0][coarse]
        assert estimate == 1
        assert self._check(client, name, rows[:16], [*P50[:2], coarse], where="id <= 16")[0][coarse] == estimate
        for fields, candidates in [([fine], False), ([*P50[:2], coarse], True)]:
            if not small_limit:
                result = self._check(client, name, rows, fields)[0]
                if candidates:
                    assert result[coarse] == estimate
                continue
            with pytest.raises(MilvusException) as exc:
                client.query(name, filter="", output_fields=fields, consistency_level="Strong")
            assert exc.value.code == 2019 and "query aggregate results exceed the limit size 32768" in exc.value.message
            # The second scan is launched from the Proxy reduce operator after merging summaries.
            assert ("[proxy-query-percentile]: node [reduce_by_groups]" in exc.value.message) == candidates
            self._check(client, name, rows, [coarse])
        self._check(client, name, rows if sealed else [], [coarse], ignore_growing=True)
        if not sealed:
            self._verify_growing_batch(client, name, len(rows))

    def test_configured_default(self):
        """38. Compare omitted and explicit counts on groups with nondivisible sizes."""
        default_buckets = 4 if os.getenv("MILVUS_PERCENTILE_FOUR_BUCKETS") == "1" else 1024
        rows = batch(range(1, 104)) + batch([7, 8, 9], 104, "small")
        with self._population(rows, True) as (client, name):
            estimates = {}
            for buckets in (None, 1, 4, 1024, 65536):
                suffix = "" if buckets is None else f",{buckets}"
                fields = [f"approx_percentile(x,{p}{suffix})" for p in ("0", ".5", ".95", "1")]
                result = self._check(client, name, rows, fields, ["service"], default_buckets=default_buckets)
                estimates[buckets] = {r["service"]: tuple(r[f] for f in fields) for r in result}
            assert estimates[None] == estimates[default_buckets]
            assert estimates[1]["A"] == (1, 1, 1, 103)
            assert estimates[4]["A"] == (1, 52, 78, 103)
            assert estimates[1024]["A"] == estimates[65536]["A"] == (1, 52, 98, 103)
            # On three rows P95 reaches the bucket maximum even with one bucket.
            assert estimates[1]["small"] == (7, 7, 9, 9)

    @pytest.mark.skipif(
        os.getenv("MILVUS_PERCENTILE_NO_QUERYVIEW") != "1", reason="Requires a Proxy built without a QueryView client"
    )
    def test_missing_queryview(self):
        """34. A server without QueryView must reject the request explicitly."""
        client, name = self._create()
        rows = batch([40, 10, 30, 20])
        self.insert(client, name, rows)
        self._raw(client, name, rows)
        for expr in P50:
            with pytest.raises(MilvusException, match="percentile requires QueryView") as exc:
                client.query(name, filter="", output_fields=["count(*)", expr])
            assert exc.value.code == 10
