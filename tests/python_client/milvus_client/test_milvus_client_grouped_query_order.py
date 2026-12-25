"""Scalar Query ordering by finalized aggregates, including hidden sort expressions."""

import random
import statistics
import zlib
from contextlib import ExitStack
from datetime import UTC, datetime

import pytest
from base.client_v2_base import TestMilvusClientV2Base
from common import common_func as cf
from common.common_type import CaseLabel
from pymilvus import DataType
from pymilvus.exceptions import MilvusException
from pymilvus.grpc_gen import common_pb2, milvus_pb2

COUNT = "count(*)"
AVG = "avg(latency)"
P95 = "percentile_cont(latency, 0.95)"
MEDIAN = "percentile_disc(latency, 0.5)"
LATENCIES = {
    "A": [10, 20, 30, 40, 50],
    "B": [100, 200, 300],
    "C": [5, None, None],
    "D": [None, None],
    "E": [60] * 4,
}


def _samples(groups):
    return [(key, value) for key, values in groups.items() for value in values]


def _random_rows():
    rng = random.Random(56583)
    for _ in range(3000):
        yield rng.randrange(100), rng.randrange(-10000, 10000)


def _dataset():
    # Keep fixtures independent via a filter and share one index/load per worker.
    normal = _samples(LATENCIES)
    percentiles = _samples({"U": [0, 10, 20, 30, 100], "V": [1, 40, 50, 60, 70], "W": [2, 3, 4, 96, 99]})
    pairs = [("east", "A"), ("east", "B"), ("east", None), ("west", "A"), (None, "A")]
    batches = [[], []]
    for part, batch in enumerate(batches):
        # String PKs route by CRC32. B is second on both shards but first globally.
        pool = iter(f"p{i}" for i in range(500) if zlib.crc32(f"p{i}".encode()) % 2 == part)

        def add(kind, service, latency, region=None):
            batch.append(
                dict(id=next(pool), kind=kind, service=service, region=region, latency=latency, vec=[0.0, 1.0])
            )

        for kind, values in (
            ("normal", normal),
            ("percentile", percentiles),
            ("extrema", _samples({"X": [1, 100], "Y": [40, 50]})),
            ("tied", _samples({"A": [30, 30, 100, 100], "B": [10, 10, 100, 100], "C": [20, 20, 100, 100]})),
            ("median", _samples({"Q": [0, 100], "R": [40, 41]})),
        ):
            for service, value in values[part::2]:
                add(kind, service, value)
        for region, service in pairs:
            add("pair", service, 1, region)
        if part == 0:
            add("pair", "B", 1, "west")
        for service in "A" * 6 + "B" * 5 if part == 0 else "B" * 5 + "C" * 6:
            add("count", service, 1)
        # Unweighted averaging of the two partial averages reverses the winner.
        for value in [1000] if part == 0 else [0] * 9:
            add("avg", "X", value)
        add("avg", "Y", 200)
    for i, (key, value) in enumerate(_random_rows()):
        batches[i % 2].append(dict(id=f"int{i}", kind="random", bucket=key, latency=value, vec=[0.0, 1.0]))
    for i, instant in enumerate(
        ["2026-01-01T00:00:00Z", "2026-01-01T08:00:00+08:00", "2026-01-01T01:00:00Z", "2026-01-01T01:00:00Z"]
    ):
        batches[i % 2].append(
            dict(id=f"time{i}", kind="time", service="XXYY"[i], region="azbc"[i], instant=instant, vec=[0.0, 1.0])
        )
    return batches


@pytest.mark.xdist_group("grouped_query_order")
class TestGroupedQueryOrder(TestMilvusClientV2Base):
    @pytest.fixture(scope="class")
    def ordered_collection(self):
        with ExitStack() as stack:
            client = self._client()
            stack.callback(client.close)
            name = cf.gen_unique_str("grouped_order")
            schema = client.create_schema(auto_id=False, enable_dynamic_field=False)
            schema.add_field("id", DataType.VARCHAR, is_primary=True, max_length=64)
            schema.add_field("kind", DataType.VARCHAR, max_length=16)
            for key in ("service", "region"):
                schema.add_field(key, DataType.VARCHAR, max_length=16, nullable=True)
            schema.add_field("latency", DataType.INT64, nullable=True)
            schema.add_field("bucket", DataType.INT32, nullable=True)
            schema.add_field("instant", DataType.TIMESTAMPTZ, nullable=True)
            schema.add_field("vec", DataType.FLOAT_VECTOR, dim=2)
            indexes = client.prepare_index_params()
            indexes.add_index("vec", index_type="FLAT", metric_type="L2")
            client.create_collection(name, schema=schema, num_shards=2, consistency_level="Strong")
            stack.callback(client.drop_collection, name)
            client.create_index(name, indexes)
            client.load_collection(name)

            first, last = _dataset()
            client.insert(name, first)
            client.flush(name)
            client.insert(name, last)

            yield client, name

    @pytest.fixture(scope="class")
    def ordered(self, ordered_collection):
        client, name = ordered_collection

        def query(*order, kind="normal", output=("service",), group=("service",), **kwargs):
            return [
                dict(r)
                for r in client.query(
                    name,
                    filter=kwargs.pop("filter", f'kind == "{kind}"'),
                    group_by_fields=list(group),
                    output_fields=list(output),
                    order_by_fields=list(order),
                    timeout=30,
                    **kwargs,
                )
            ]

        return query

    @pytest.mark.parametrize(
        ("order", "expected"),
        [
            pytest.param("count(*):desc", "AEBCD", marks=pytest.mark.tags(CaseLabel.L0)),
            pytest.param("count(*)", "DBCEA", marks=pytest.mark.tags(CaseLabel.L1)),
            pytest.param("count(latency):asc", "DCBEA", marks=pytest.mark.tags(CaseLabel.L0)),
            pytest.param("count(distinct latency)", "DCEBA", marks=pytest.mark.tags(CaseLabel.L0)),
            pytest.param("sum(latency):desc:nulls_last", "BEACD", marks=pytest.mark.tags(CaseLabel.L1)),
            pytest.param("avg(latency):desc", "DBEAC", marks=pytest.mark.tags(CaseLabel.L0)),
            pytest.param("AVG(latency):desc:nulls_last", "BEACD", marks=pytest.mark.tags(CaseLabel.L0)),
            pytest.param("min(latency):asc", "CAEBD", marks=pytest.mark.tags(CaseLabel.L1)),
            pytest.param("max(latency):asc:nulls_first", "DCAEB", marks=pytest.mark.tags(CaseLabel.L1)),
            pytest.param("stddev_samp(latency):desc:nulls_last", "BAECD", marks=pytest.mark.tags(CaseLabel.L1)),
            pytest.param("var_samp(latency):desc:nulls_last", "BAECD", marks=pytest.mark.tags(CaseLabel.L1)),
            pytest.param("var_pop(latency):desc:nulls_last", "BACED", marks=pytest.mark.tags(CaseLabel.L1)),
            pytest.param("stddev_pop(latency):desc:nulls_last", "BACED", marks=pytest.mark.tags(CaseLabel.L1)),
            pytest.param(P95 + ":desc:nulls_last", "BEACD", marks=pytest.mark.tags(CaseLabel.L0)),
            pytest.param(
                "approx_percentile(latency, 0.5):desc:nulls_last", "BEACD", marks=pytest.mark.tags(CaseLabel.L1)
            ),
        ],
    )
    def test_hidden_order(self, ordered, order, expected):
        assert ordered(order) == [{"service": key} for key in expected]

    @pytest.mark.tags(CaseLabel.L0)
    def test_global_winner(self, ordered):
        for kind, expr, expected in [
            ("count", COUNT, [("B", 10), ("A", 6), ("C", 6)]),
            ("avg", AVG, [("Y", 200.0), ("X", 100.0)]),
            ("avg", "sum(latency)", [("X", 1000), ("Y", 400)]),
        ]:
            rows = [{"service": k, expr: v} for k, v in expected]
            assert ordered(expr + ":desc", kind=kind, output=["service", expr]) == rows
            assert ordered(expr + ":desc", kind=kind, limit=1) == [{"service": expected[0][0]}]

    @pytest.mark.tags(CaseLabel.L0)
    def test_filter_and_reordered_projection(self, ordered):
        assert ordered(
            "count(*):desc", filter='kind == "normal" and latency > 40', output=["sum(latency)", "service", AVG]
        ) == [
            {"service": "E", AVG: 60.0, "sum(latency)": 240},
            {"service": "B", AVG: 200.0, "sum(latency)": 600},
            {"service": "A", AVG: 50.0, "sum(latency)": 50},
        ]

    @pytest.mark.tags(CaseLabel.L0)
    @pytest.mark.parametrize(
        ("keys", "expected"),
        [
            (["count(*):desc"], "AEBCD"),
            (["count(*):desc", "service:desc"], "AECBD"),
            (["count(*):desc", "count(latency)"], "AECBD"),
        ],
    )
    def test_page_boundary_inside_tie(self, ordered, keys, expected):
        full = [{"service": key} for key in expected]
        assert ordered(*keys) == full
        for offset in (0, 1, 3, 5, 9):
            assert ordered(*keys, offset=offset, limit=2) == full[offset : offset + 2]

    @pytest.mark.tags(CaseLabel.L1)
    def test_hidden_extrema_reverse_order(self, ordered):
        """Minimum and maximum must select opposite winners on overlapping ranges."""
        for expr, keys in [("min", "XY"), ("max", "YX")]:
            assert ordered(f"{expr}(latency)", kind="extrema") == [{"service": k} for k in keys]

    @pytest.mark.tags(CaseLabel.L1)
    def test_secondary_percentile_breaks_ties(self, ordered):
        """Every P95 is 100. The exact-rank small groups have medians 10, 20, 30."""
        for direction, keys in [("asc", "BCA"), ("desc", "ACB")]:
            order = [P95 + ":desc", f"approx_percentile(latency, 0.5, 1024):{direction}"]
            expected = [{"service": k} for k in keys]
            assert ordered(*order, kind="tied") == expected
            for offset in range(4):
                assert ordered(*order, kind="tied", offset=offset, limit=1) == expected[offset : offset + 1]

    @pytest.mark.tags(CaseLabel.L1)
    def test_repeated_projection_on_wire(self, ordered_collection):
        """A row dictionary loses repeated columns. Inspect the populated and empty gRPC pages."""
        client, name = ordered_collection
        fields = [" avg(latency) ", "service", AVG, "AVG(latency)"]
        names = [field.strip() for field in fields]
        stub = client._get_connection()._stub
        for offset in (0, 5):
            params = dict(
                group_by_fields="service",
                order_by_fields="AVG( latency ):desc:nulls_last",
                limit="2",
                offset=str(offset),
            )
            request = milvus_pb2.QueryRequest(
                collection_name=name,
                expr='kind == "normal"',
                output_fields=fields,
                consistency_level=common_pb2.Strong,
                query_params=[common_pb2.KeyValuePair(key=k, value=v) for k, v in params.items()],
            )
            response = stub.Query(request, timeout=30)
            assert response.status.code == 0 and response.status.error_code == 0, response.status
            assert list(response.output_fields) == names
            columns = response.fields_data
            assert [col.field_name for col in columns] == names
            assert [col.type for col in columns] == [
                DataType.DOUBLE,
                DataType.VARCHAR,
                DataType.DOUBLE,
                DataType.DOUBLE,
            ]
            for index, col in enumerate(columns):
                values = col.scalars.string_data.data if index == 1 else col.scalars.double_data.data
                expected = ["B", "E"] if index == 1 else [200.0, 60.0]
                if offset:
                    expected = []
                assert list(values) == expected
                valid = col.valid_data or col.scalars.valid_data
                if valid:
                    assert list(valid) == [True] * len(expected)

    @pytest.mark.tags(CaseLabel.L1)
    def test_nullable_group_keys(self, ordered):
        pairs = [("east", "B"), ("east", "A"), ("west", "A"), (None, "A"), ("east", None), ("west", "B")]
        expected = [{"region": r, "service": s, COUNT: 2 if i < 5 else 1} for i, (r, s) in enumerate(pairs)]
        for offset in range(0, 7, 2):
            assert (
                ordered(
                    "count(*):desc",
                    "service:desc:nulls_last",
                    kind="pair",
                    group=["region", "service"],
                    output=["region", "service", COUNT],
                    limit=2,
                    offset=offset,
                )
                == expected[offset : offset + 2]
            )

    @pytest.mark.tags(CaseLabel.L1)
    def test_hidden_percentile_and_projected_median(self, ordered):
        keys = [P95 + ":desc", "approx_percentile(latency, 0.5, 1)"]
        for offset, (service, med, p95) in enumerate([("W", 4, 98.4), ("U", 20, 86.0)]):
            hidden = ordered(*keys, kind="percentile", output=["service", MEDIAN], limit=1, offset=offset)
            assert hidden == [{"service": service, MEDIAN: med}]
            assert ordered(*keys, kind="percentile", output=["service", MEDIAN, P95], limit=1, offset=offset) == [
                {**hidden[0], P95: pytest.approx(p95)}
            ]
        assert ordered(*keys, kind="percentile", limit=1, offset=3) == []

    @pytest.mark.tags(CaseLabel.L1)
    def test_discrete_and_continuous_medians_reverse_order(self, ordered):
        for expr, expected in [
            (MEDIAN, [("R", 40), ("Q", 0)]),
            ("percentile_cont(latency, 0.5)", [("Q", 50.0), ("R", 40.5)]),
        ]:
            assert ordered(expr + ":desc", kind="median", output=["service", expr]) == [
                {"service": k, expr: v} for k, v in expected
            ]
            assert ordered(expr + ":desc", kind="median", limit=1) == [{"service": expected[0][0]}]

    @pytest.mark.tags(CaseLabel.L1)
    def test_all_null_and_singleton(self, ordered):
        cols = [COUNT, "count(latency)", AVG, "stddev_samp(latency)", "stddev_pop(latency)"]
        assert ordered(
            "count(*):desc", filter='kind == "normal" and service in ["C","D"]', output=["service", *cols]
        ) == [
            {"service": "C", **dict(zip(cols, [3, 1, 5.0, None, 0.0], strict=True))},
            {"service": "D", **dict(zip(cols, [2, 0, None, None, None], strict=True))},
        ]

    @pytest.mark.tags(CaseLabel.L1)
    @pytest.mark.parametrize(
        ("order", "extra", "reason"),
        [
            ("sum(vec)", {}, "does not support data type FloatVector"),
            ("avg(service)", {}, "does not support data type VarChar"),
            ("count(*)", {"limit": -1}, "limit [-1] is invalid"),
            ("count(*)", {"group": [], "output": [COUNT]}, "requires GROUP BY"),
            ("latency:desc", {}, "can only reference GROUP BY"),
            ("count(*) desc", {}, "with a colon before the direction"),
            ("count(*):desc:nulls_first:nulls_last", {}, "too many ORDER BY options"),
            ("count(*)", {"limit": 0}, "limit [0] is invalid"),
            ("count(*)", {"offset": -1}, "offset [-1] is invalid"),
            ("count(*)", {"output": ["*"]}, "output field '*' is not allowed"),
            ("count(*)", {"output": ["latency"]}, "output field 'latency' is not allowed"),
            ("count(distinct *)", {}, "DISTINCT requires a field"),
            ("avg(latency):nulls_last", {}, "invalid order direction"),
            ("avg(latency):desc:first", {}, "invalid null ordering"),
            ("percentile_cont(latency, 95)", {}, "percentile p"),
            ("approx_percentile(latency, 0.5, 65537)", {}, "bucket count"),
            (
                "approx_percentile(latency, 0.95, 512)",
                {"output": ["service", "approx_percentile(latency, 0.5, 128)"]},
                "must use the same bucket count",
            ),
            ("count(*", {}, "unclosed '('"),
            (P95, {"filter": "random_sample(0.5)"}, "random_sample is not supported with exact percentile"),
        ],
    )
    def test_invalid_aggregate_order(self, ordered, order, extra, reason):
        with pytest.raises(MilvusException) as error:
            ordered(order, **{"limit": 2, **extra})
        assert error.value.code == 1100
        assert reason in error.value.message

    @pytest.mark.tags(CaseLabel.L1)
    @pytest.mark.parametrize("direction", ["asc", "desc"])
    def test_middle_page_matches_input(self, ordered, direction):
        groups = {}
        for key, value in _random_rows():
            groups.setdefault(key, []).append(value)
        for expr, aggregate in [
            (COUNT, len),
            ("sum(latency)", sum),
            ("min(latency)", min),
            ("max(latency)", max),
            (AVG, statistics.fmean),
            ("stddev_samp(latency)", statistics.stdev),
            (P95, lambda values: statistics.quantiles(values, n=100, method="inclusive")[94]),
        ]:
            values = {key: aggregate(rows) for key, rows in groups.items()}
            sign = 1 if direction == "asc" else -1
            keys = sorted(values, key=lambda k: (sign * values[k], k))[20:30]
            actual = ordered(
                f"{expr}:{direction}", kind="random", group=["bucket"], output=[expr, "bucket"], limit=10, offset=20
            )
            assert [row["bucket"] for row in actual] == keys, expr
            assert [row[expr] for row in actual] == pytest.approx([values[k] for k in keys], rel=1e-9, abs=1e-9), expr

    @pytest.mark.tags(CaseLabel.L1)
    def test_string_extrema_and_timestamp_equivalence(self, ordered):
        for expr, expected in [("min(region)", [("X", "a"), ("Y", "b")]), ("max(region)", [("Y", "c"), ("X", "z")])]:
            assert ordered(expr, kind="time", output=["service", expr]) == [
                {"service": k, expr: v} for k, v in expected
            ]
        rows = ordered("count(*):desc", kind="time", group=["instant"], output=["instant", COUNT])
        assert [(datetime.fromisoformat(str(r["instant"])).astimezone(UTC), r[COUNT]) for r in rows] == [
            (datetime(2026, 1, 1, h, tzinfo=UTC), 2) for h in (0, 1)
        ]
        for expr in ("max(instant)", "percentile_cont(instant, 0.5)"):
            assert ordered(expr + ":desc", kind="time") == [{"service": "Y"}, {"service": "X"}]

    @pytest.mark.tags(CaseLabel.L1)
    def test_approximate_rank_and_page(self, ordered):
        # Compare pages with the same layout, not with exact percentile order.
        groups = {}
        for k, v in _random_rows():
            groups.setdefault(k, []).append(v)
        for buckets in (8, 1024):
            expr = f"approx_percentile(latency, 0.95, {buckets})"
            params = dict(kind="random", group=["bucket"], output=["bucket", expr])
            rows = ordered(expr + ":desc", **params)
            assert len(rows) == len(groups)
            assert {r["bucket"] for r in rows} == groups.keys()
            for r in rows:
                values = groups[r["bucket"]]
                v = r[expr]
                target = (95 * len(values) + 99) // 100
                assert v in values
                assert sum(x < v for x in values) < target
                assert (target - sum(x <= v for x in values)) * buckets < len(values)
            expected = sorted(rows, key=lambda r: (-r[expr], r["bucket"]))
            assert rows == expected
            assert ordered(expr + ":desc", limit=10, offset=10, **params) == expected[10:20]

    @pytest.mark.tags(CaseLabel.L1)
    def test_group_key_order_still_requires_limit(self, ordered):
        with pytest.raises(MilvusException) as error:
            ordered("service:desc", output=["service", COUNT])
        assert error.value.code == 1100
        assert "ORDER BY requires explicit limit" in error.value.message
        assert ordered("service:desc", output=["service", COUNT], limit=2) == [
            {"service": "E", COUNT: 4},
            {"service": "D", COUNT: 2},
        ]
        rows = ordered(output=["service", COUNT])
        assert len(rows) == len(LATENCIES)
        assert {r["service"]: r[COUNT] for r in rows} == {k: len(vs) for k, vs in LATENCIES.items()}
