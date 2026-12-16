"""QueryScan Grep regressions through MilvusClient's public Query path.

Requires PyMilvus 3.1.0rc104 or later with QueryScan support and the grep DSL.
For a local SDK checkout, prepend its repository root to PYTHONPATH.
Tests verify public API results and invalid-parameter errors with Strong
consistency. No external corpus or special server configuration is required.
"""

import time
from concurrent.futures import ThreadPoolExecutor

import pytest
from base.client_v2_base import TestMilvusClientV2Base
from common import common_func as cf
from common.common_type import CaseLabel
from pymilvus import DataType, FunctionChain, FunctionChainStage, MilvusException, StructFieldSchema
from pymilvus.exceptions import ParamError


def _grep_chain(arguments="-F -e timeout", output="matches", export=True, field="text"):
    return FunctionChain(
        FunctionChainStage.QUERY_SCAN,
        name="scan",
        output_columns=[output] if export else [],
    ).grep(field, arguments=arguments, output=output)


def _literal_details(text, pattern="timeout"):
    """Independent oracle with original line coordinates and UTF-8 byte spans."""
    if not pattern:
        raise ValueError("Empty patterns require explicit zero-width expectations")
    if not text:
        return []
    lines = text.split("\n")
    if text.endswith("\n"):
        lines.pop()
    details = []
    absolute_offset = 0
    for line_number, line in enumerate(lines, 1):
        content = line.encode("utf-8")
        needle = pattern.encode("utf-8")
        starts, ends = [], []
        position = content.find(needle)
        while position >= 0:
            starts.append(position)
            ends.append(position + len(needle))
            position = content.find(needle, ends[-1])
        if starts:
            details.append(
                {
                    "type": "match",
                    "text": line + ("\n" if line_number < len(lines) or text.endswith("\n") else ""),
                    "line_number": line_number,
                    "absolute_offset": absolute_offset,
                    "starts": starts,
                    "ends": ends,
                }
            )
        absolute_offset += len(content) + 1
    return details


def _literal_context_details(text, before=0, after=0, max_count=None, pattern="timeout"):
    """Union windows around the first max_count hits; keep all original spans.

    Matches inside the final after-context retain spans but do not open another
    window. This oracle does not parse rg arguments or reproduce its scanner.
    """
    matches = _literal_details(text, pattern)
    anchors = matches if max_count is None else matches[:max_count]
    if not anchors:
        return []
    lines = text.split("\n")
    if text.endswith("\n"):
        lines.pop()
    selected = set()
    for match in anchors:
        index = match["line_number"] - 1
        selected.update(range(max(0, index - before), min(len(lines), index + after + 1)))
    by_number = {match["line_number"]: match for match in matches}
    result, offset = [], 0
    for index, content in enumerate(lines):
        if index in selected:
            result.append(
                by_number.get(
                    index + 1,
                    {
                        "type": "context",
                        "text": content + ("\n" if index + 1 < len(lines) or text.endswith("\n") else ""),
                        "starts": [],
                        "ends": [],
                        "line_number": index + 1,
                        "absolute_offset": offset,
                    },
                )
            )
        offset += len(content.encode("utf-8")) + 1
    return result


class TestMilvusClientGrep(TestMilvusClientV2Base):
    output_fields = ["id", "text", "revision", "note", "metadata", "numbers", "vector"]

    def _create(self, client, text_type=DataType.VARCHAR, string_pk=False, **kwargs):
        name = cf.gen_unique_str("grep_query")
        schema = client.create_schema(auto_id=False, enable_dynamic_field=False)
        pk_options = {"max_length": 64} if string_pk else {}
        schema.add_field("id", DataType.VARCHAR if string_pk else DataType.INT64, is_primary=True, **pk_options)
        text_options = {"max_length": 65535} if text_type == DataType.VARCHAR else {}
        schema.add_field("text", text_type, nullable=True, **text_options)
        schema.add_field("revision", DataType.INT64)
        schema.add_field("note", DataType.VARCHAR, max_length=128, nullable=True)
        schema.add_field("metadata", DataType.JSON)
        schema.add_field("numbers", DataType.ARRAY, element_type=DataType.INT64, max_capacity=4)
        schema.add_field("vector", DataType.FLOAT_VECTOR, dim=2)
        index = client.prepare_index_params()
        index.add_index(field_name="vector", index_type="FLAT", metric_type="L2")
        self.create_collection(client, name, schema=schema, index_params=index, consistency_level="Strong", **kwargs)
        return name

    @staticmethod
    def _row(pk, text, revision=0):
        return {
            "id": pk,
            "text": text,
            "revision": revision,
            "note": None if revision % 2 == 0 else f"note-{pk}-{revision}",
            "metadata": {"pk": pk, "revision": revision},
            "numbers": [revision, revision + 1],
            "vector": [float(revision), 1.0],
        }

    def _query(self, client, name, *, arguments="-F -e timeout", output="matches", export=True, **kwargs):
        result, _ = self.query(
            client,
            name,
            filter=kwargs.pop("filter", "revision >= 0"),
            output_fields=kwargs.pop("output_fields", self.output_fields),
            function_chains=[_grep_chain(arguments, output, export)],
            consistency_level="Strong",
            **kwargs,
        )
        return result

    def _assert_rows(self, actual, rows, *, pattern="timeout", offset=0, limit=None, output="matches", export=True):
        expected = []
        for row in sorted(rows, key=lambda row: row["id"]):
            details = _literal_details(row["text"], pattern)
            if details:
                value = dict(row)
                if export:
                    value[output] = {"items": details}
                expected.append(value)
        expected = expected[offset : None if limit is None else offset + limit]
        # Compare full rows in returned order: sorting actual rows would hide
        # pagination bugs, and checking only IDs would miss late-read misalignment.
        assert list(actual) == expected

    @pytest.mark.tags(CaseLabel.L1)
    @pytest.mark.parametrize("text_type", [DataType.VARCHAR, DataType.TEXT])
    @pytest.mark.parametrize("phase", ["growing", "sealed", "sealed_ngram"])
    def test_grep_count_and_existence(self, text_type, phase):
        client = self._client()
        name = self._create(client, text_type)
        rows = [self._row(i, "ordinary") for i in range(2048)]
        texts = [None, "", "\n", "before\ntimeout timeout\nmiss\ntimeout\n", "timeout\n", "timeout " * 4000]
        rows.extend(self._row(2048 + i, text) for i, text in enumerate(texts))
        if phase == "sealed_ngram":
            self.release_collection(client, name)
            index = client.prepare_index_params()
            index.add_index(
                field_name="text", index_name="text_ngram", index_type="NGRAM", params={"min_gram": 3, "max_gram": 4}
            )
            self.create_index(client, name, index)
        self.insert(client, name, rows)
        if phase != "growing":
            self.flush(client, name)
            if phase == "sealed_ngram":
                assert self.wait_for_index_ready(client, name, "text_ngram", timeout=180)
            self.release_collection(client, name)
            self.load_collection(client, name)
        for flags, exists, cap in [
            ("-c", False, None),
            ("--count -C100", False, None),
            ("-c -m1", False, 1),
            ("-c -m8", False, 8),
            ("-l", True, None),
            ("--files-with-matches -C100", True, None),
            ("-cl", True, None),
            ("-lc", True, None),
        ]:
            expected = []
            for pk, total in [(2051, 2), (2052, 1), (2053, 1)]:
                value = {} if exists else {"count": total if cap is None else min(total, cap)}
                expected.append({"id": pk, "matches": value})
            for limit, offset in [(None, 0), (1, 0), (2, 1)]:
                actual = self._query(
                    client,
                    name,
                    arguments=f"{flags} -F -e timeout -e timeout",
                    output_fields=["id"],
                    limit=limit,
                    offset=offset,
                    ignore_growing=phase != "growing",
                )
                assert (
                    list(actual) == expected[offset:]
                    if limit is None
                    else list(actual) == expected[offset : offset + limit]
                )
        for flags in ["-c", "-l"]:
            assert (
                list(self._query(client, name, arguments=f"{flags} -m0 -e '['", output_fields=["id"], limit=10)) == []
            )
            assert list(self._query(client, name, arguments=f"{flags} -e absent", output_fields=["id"], limit=10)) == []
        actual = self._query(
            client, name, arguments='-c -e ""', filter="id >= 2048 and id <= 2052", output_fields=["id"], limit=10
        )
        assert list(actual) == [
            {"id": pk, "matches": {"count": count}} for pk, count in [(2050, 1), (2051, 4), (2052, 1)]
        ]
        for flags in ["-c", "-l"]:
            hidden = self._query(
                client, name, arguments=f"{flags} -e timeout", output_fields=["id"], export=False, limit=10
            )
            assert list(hidden) == [{"id": pk} for pk in [2051, 2052, 2053]]

    @pytest.mark.tags(CaseLabel.L1)
    @pytest.mark.parametrize("text_type", [DataType.VARCHAR, DataType.TEXT])
    @pytest.mark.parametrize("sealed", [False, True], ids=["growing", "sealed"])
    def test_grep_element_filter_paging(self, text_type, sealed):
        """Element lists, complete arrays and Grep details share document selection."""
        client = self._client()
        name = cf.gen_unique_str("grep_elements")
        schema = client.create_schema(auto_id=False, enable_dynamic_field=False)
        schema.add_field("id", DataType.INT64, is_primary=True)
        schema.add_field("vector", DataType.FLOAT_VECTOR, dim=2)
        schema.add_field("text", text_type, **({"max_length": 1024} if text_type == DataType.VARCHAR else {}))
        items = StructFieldSchema()
        items.name = "items"
        items.max_capacity = 10
        items.add_field("price", DataType.INT64)
        schema.add_struct_field(items)
        indexes = client.prepare_index_params()
        indexes.add_index(field_name="vector", index_type="FLAT", metric_type="L2")
        self.create_collection(client, name, schema=schema, index_params=indexes, consistency_level="Strong")
        prices = {
            1: [90, 90, 90, 90, 90, 90],
            2: [10, 60, 70, 20, 30, 80],
            3: [60, 20, 30, 70],
            4: [10, 20],
        }
        rows = {
            pk: {
                "id": pk,
                "text": "ordinary" if pk == 1 else f"timeout doc{pk}",
                "items": [{"price": price} for price in values],
            }
            for pk, values in prices.items()
        }
        self.insert(client, name, [dict(row, vector=[0.0, 1.0]) for row in rows.values()])
        if sealed:
            self.flush(client, name)
            self.release_collection(client, name)
            self.load_collection(client, name)

        # The first document has enough elements to fill a page but fails Grep.
        # The last matches Grep but has no selected elements.
        selected = [(2, 1), (2, 2), (2, 5), (3, 0), (3, 3)]
        for limit, offset in [(None, 0), (1, 0), (2, 0), (4, 0), (3, 1), (2, 3), (2, 20)]:
            actual = self._query(
                client,
                name,
                filter="element_filter(items, $[price] > 50)",
                output_fields=["id", "text", "items"],
                limit=limit,
                offset=offset,
                ignore_growing=sealed,
            )
            page = selected[offset:] if limit is None else selected[offset : offset + limit]
            expected = [
                dict(rows[pk], offset=index, matches={"items": _literal_details(rows[pk]["text"])})
                for pk, index in page
            ]
            # Compare full rows in returned order, including repeated document
            # arrays and document-specific details for every selected element.
            assert list(actual) == expected, (limit, offset, actual)
            for flag in ["-c", "-l"]:
                summary = self._query(
                    client,
                    name,
                    arguments=f"{flag} -e timeout",
                    filter="element_filter(items, $[price] > 50)",
                    output_fields=["id", "text", "items"],
                    limit=limit,
                    offset=offset,
                    ignore_growing=sealed,
                )
                payload = {} if flag == "-l" else {"count": 1}
                assert list(summary) == [dict(rows[pk], offset=index, matches=payload) for pk, index in page]

        for arguments, threshold in [("-F -e absent", 50), ("-F -e timeout", 100)]:
            assert (
                self._query(
                    client,
                    name,
                    arguments=arguments,
                    filter=f"element_filter(items, $[price] > {threshold})",
                    output_fields=["id", "text", "items"],
                    limit=4,
                    ignore_growing=sealed,
                )
                == []
            )

    @pytest.mark.tags(CaseLabel.L1)
    @pytest.mark.parametrize("text_type", [DataType.VARCHAR, DataType.TEXT])
    def test_grep_sealed_ngram_matches_scan(self, text_type):
        """Loaded NGRAM and raw sealed collections return identical rows/details."""
        client = self._client()
        indexed = self._create(client, text_type)
        raw = self._create(client, text_type)
        # Exceed the default 1024-row index-build threshold and the 256-row
        # VARCHAR prefix budget. Sparse hits and a large limit leave an unread
        # suffix for NGRAM instead of completing inside the prefix.
        texts = [
            None,
            "",
            "unrelated",
            "中文\ntimeout timeout\nsecond timeout\r\n",
            "TIMEOUT mixed case ERROR error",
            "timeout",
            "pretimeoutpost",
            "warning then timeout",
            "timeout then warning",
            "time imeo meou eout",  # All timeout grams, but no exact match.
        ]
        rows = [
            self._row(pk, texts[(pk // 97) % len(texts)] if pk % 97 == 0 else f"ordinary row {pk}", pk)
            for pk in range(2048)
        ]
        for name in (indexed, raw):
            self.release_collection(client, name)
        ngram = client.prepare_index_params()
        ngram.add_index(
            field_name="text", index_name="text_ngram", index_type="NGRAM", params={"min_gram": 3, "max_gram": 4}
        )
        self.create_index(client, indexed, ngram)
        for name in (indexed, raw):
            self.insert(client, name, rows)
            self.flush(client, name)
        assert self.wait_for_index_ready(client, indexed, "text_ngram", timeout=180)
        info, _ = self.describe_index(client, indexed, "text_ngram")
        assert info["index_type"] == "NGRAM", info
        assert info["indexed_rows"] == len(rows), info
        assert info["pending_index_rows"] == 0, info
        for name in (indexed, raw):
            self.load_collection(client, name)

        cases = [
            ("-F -e timeout", "revision >= 0", 2048, 0),
            ("-i -e error", "revision >= 0", 2048, 0),
            ("-w -e timeout", "revision >= 0", 2048, 0),
            ("-x -e timeout", "revision >= 0", 2048, 0),
            ('-e "timeout.*warning"', "revision >= 0", 2048, 0),
            ("-e timeout -e warning", "revision >= 0", 2048, 0),
            ("-F -e timeout", "revision >= 300", 2, 1),
            ("-F -e absent", "revision >= 0", 2048, 0),
        ]
        for arguments, expression, limit, offset in cases:
            options = {"arguments": arguments, "filter": expression, "limit": limit, "offset": offset}
            baseline = self._query(client, raw, **options)
            actual = self._query(client, indexed, **options)
            assert list(actual) == list(baseline), (text_type, options)
            if arguments.startswith("-F"):
                self._assert_rows(
                    actual,
                    [row for row in rows if expression == "revision >= 0" or row["revision"] >= 300],
                    pattern="absent" if arguments == "-F -e absent" else "timeout",
                    limit=limit,
                    offset=offset,
                )
            else:
                assert baseline, (text_type, options)

    @pytest.mark.tags(CaseLabel.L1)
    @pytest.mark.parametrize("text_type", [DataType.VARCHAR, DataType.TEXT])
    @pytest.mark.parametrize("string_pk", [False, True])
    def test_grep_projection_and_paging(self, text_type, string_pk):
        """Check all projected fields and decoded JSON with Strong consistency."""
        client = self._client()
        name = self._create(client, text_type, string_pk)
        texts = {
            10: None,
            20: "",
            30: "unrelated",
            40: "中文\r\n\n超时 timeout timeout\nsecond timeout\r\n",
            50: "timeout fifty",
            60: "timeout sixty",
            70: "timeout seventy",
        }
        rows = [
            self._row(f"pk-{pk:03}" if string_pk else pk, texts[pk], i)
            for i, pk in enumerate([70, 20, 60, 10, 50, 30, 40])
        ]
        self.insert(client, name, rows)
        for limit, offset in [(1, 0), (2, 1), (2, 3), (2, 20)]:
            result = self._query(client, name, limit=limit, offset=offset)
            self._assert_rows(result, rows, limit=limit, offset=offset)
        for export in [False, True]:
            result = self._query(client, name, output="renamed_hits", export=export)
            self._assert_rows(result, rows, output="renamed_hits", export=export)
        result = self._query(client, name, filter="revision >= 4", limit=20)
        self._assert_rows(result, [row for row in rows if row["revision"] >= 4])
        assert self._query(client, name, filter="revision < 0", limit=20) == []
        assert self._query(client, name, arguments="-F -e absent", limit=20) == []

    @pytest.mark.tags(CaseLabel.L1)
    def test_grep_interleaved_inserts_and_paging(self):
        """Interleaved inserts must page correctly with Strong consistency."""
        client = self._client()
        name = self._create(client)
        rows = []
        for batch in range(3):
            incoming = [
                self._row(pk, f"timeout document-{pk}" if batch != 0 and pk % 5 == 0 else "skip", pk)
                for pk in range(batch, 96, 3)
            ]
            self.insert(client, name, list(reversed(incoming)))
            rows.extend(incoming)
        self._assert_rows(self._query(client, name, limit=100), rows)
        for limit, offset in [(1, 0), (7, 1), (7, 10), (8, 90)]:
            result = self._query(client, name, limit=limit, offset=offset)
            self._assert_rows(result, rows, limit=limit, offset=offset)

    @pytest.mark.tags(CaseLabel.L1)
    @pytest.mark.parametrize("text_type", [DataType.VARCHAR, DataType.TEXT])
    def test_grep_upsert_delete_visibility(self, text_type):
        """New versions change match eligibility, details and ordinary fields together."""
        client = self._client()
        name = self._create(client, text_type)
        initial = [self._row(pk, "skip" if pk == 20 else f"timeout old-{pk}") for pk in [10, 20, 30, 40, 50]]
        self.insert(client, name, initial)
        updates = [
            self._row(10, "no longer matches", 1),
            self._row(20, "timeout newly matching", 2),
            self._row(30, "超时 timeout new details", 3),
        ]
        self.upsert(client, name, updates)
        self.delete(client, name, ids=[40])
        current = updates + [initial[-1]]
        # Establish ordinary Query visibility before checking Grep selection.
        ordinary, _ = self.query(
            client, name, filter="revision >= 0", output_fields=self.output_fields, limit=20, consistency_level="Strong"
        )
        assert sorted(ordinary, key=lambda row: row["id"]) == sorted(current, key=lambda row: row["id"])
        self._assert_rows(self._query(client, name, limit=20), current)
        self._assert_rows(self._query(client, name, limit=1, offset=1), current, limit=1, offset=1)

    @pytest.mark.tags(CaseLabel.L1)
    def test_grep_empty_collection(self):
        client = self._client()
        name = self._create(client)
        assert self._query(client, name, limit=10) == []

    @pytest.mark.tags(CaseLabel.L1)
    @pytest.mark.parametrize("sealed", [False, True], ids=["growing", "sealed"])
    @pytest.mark.parametrize("fixed", [False, True], ids=["regex", "literal"])
    def test_grep_boundary_last_option_wins(self, sealed, fixed):
        client = self._client()
        name = self._create(client)
        texts = ["timeout", "a timeout b", "timeouts", "timeout_code", " timeout ", "timeout\nmiss"]
        rows = [self._row(i + 1, text) for i, text in enumerate(texts)]
        self.insert(client, name, rows)
        if sealed:
            self.flush(client, name)
            self.release_collection(client, name)
            self.load_collection(client, name)
        for flags, ids in [
            ("-w -x", [1, 6]),
            ("-x -w", [1, 2, 5, 6]),
            ("-wx", [1, 6]),
            ("-xw", [1, 2, 5, 6]),
            ("--word-regexp --line-regexp", [1, 6]),
            ("--line-regexp --word-regexp", [1, 2, 5, 6]),
            ("-x --word-regexp -x", [1, 6]),
            ("-w --line-regexp -w", [1, 2, 5, 6]),
        ]:
            arguments = f"{'-F ' if fixed else ''}{flags} -e timeout"
            actual = self._query(client, name, arguments=arguments, limit=10, ignore_growing=sealed)
            self._assert_rows(actual, [row for row in rows if row["id"] in ids])

    @pytest.mark.tags(CaseLabel.L1)
    @pytest.mark.parametrize("text_type", [DataType.VARCHAR, DataType.TEXT])
    def test_grep_short_equals_values(self, text_type):
        client = self._client()
        name = self._create(client, text_type)
        texts = ["timeout", "=timeout", "TIMEOUT", "other"]
        self.insert(client, name, [self._row(i, text) for i, text in enumerate(texts)])
        for arguments, ids in [
            ("-e=timeout", [0, 1]),
            ("-e==timeout", [1]),
            ("-e =timeout", [1]),
            ("-Fie=timeout", [0, 1, 2]),
            ("-e=", [0, 1, 2, 3]),
            ("-e= -m=+0", []),
        ]:
            actual = self._query(client, name, arguments=arguments, output_fields=["id"], export=False, limit=10)
            assert list(actual) == [{"id": pk} for pk in ids], arguments

    @pytest.mark.tags(CaseLabel.L2)
    def test_grep_concurrent_requests(self):
        """Different patterns, caps and output names must not share request state."""
        client = self._client()
        name = self._create(client)
        rows = [self._row(i, f"{'timeout' if i % 2 else 'warning'} row-{i}", i) for i in range(32)]
        self.insert(client, name, rows)

        def check(index):
            pattern = "timeout" if index % 2 else "warning"
            limit = index % 5 + 1
            output = f"hits_{index}"
            result = client.query(
                name,
                filter="revision >= 0",
                output_fields=self.output_fields,
                function_chains=[_grep_chain(f"-F -e {pattern}", output)],
                limit=limit,
                consistency_level="Strong",
                timeout=120,
            )
            self._assert_rows(result, rows, pattern=pattern, limit=limit, output=output)

        with ThreadPoolExecutor(max_workers=8) as pool:
            list(pool.map(check, range(32)))

    @pytest.mark.tags(CaseLabel.L2)
    @pytest.mark.parametrize(
        "arguments,reason,code",
        [
            ("-U -e timeout", "unsupported grep option", 1100),
            ("--count=true -e timeout", "does not accept a value", 1100),
            ("--files-with-matches=1 -e timeout", "does not accept a value", 1100),
            ("-c -C-1 -e timeout", "unsigned decimal integer", 1100),
            ("-l -e '['", "invalid regex", 2042),
            ("-c -e '['", "invalid regex", 2042),
            ("-A-1 -e timeout", "unsigned decimal integer", 1100),
            ("-B++1 -e timeout", "unsigned decimal integer", 1100),
            ("--after-context=abc -e timeout", "unsigned decimal integer", 1100),
            ("--context= -e timeout", "unsigned decimal integer", 1100),
            ("-C18446744073709551616 -e timeout", "unsigned decimal integer", 1100),
            ("-e timeout -B", "requires a count", 1101),
            ("-e timeout --before-context", "requires a count", 1101),
            ("timeout", "requires -e/--regexp", 1100),
            ("-e", "requires a pattern", 1101),
            ("-m0 -e", "requires a pattern", 1101),
            ("-m0 -e timeout --unknown", "unsupported grep option", 1100),
            ("", "requires at least one", 1101),
            ("-m -e timeout", "unsigned decimal integer", 1100),
            ("-e timeout -m", "requires a count", 1101),
            ("-m -1 -e timeout", "unsigned decimal integer", 1100),
            ("--max-count=abc -e timeout", "unsigned decimal integer", 1100),
            ("--max-count=18446744073709551616 -e timeout", "unsigned decimal integer", 1100),
            ('-e "timeout', "unclosed quote", 1100),
            ("-e timeout -- file.txt", "positional arguments", 1100),
            ('-e "["', "invalid regex", 2042),
            (r'-e "(?=timeout)"', "invalid regex", 2042),
            ('-e "foo\nbar"', "literal LF", 1100),
            ('-e "foo\x00bar"', "NUL", 1100),
        ],
    )
    def test_grep_invalid_arguments_and_recovery(self, arguments, reason, code):
        client = self._client()
        name = self._create(client)
        rows = [self._row(1, "timeout")]
        self.insert(client, name, rows)
        # Invoke the public API directly so a wrapper cannot treat an error as
        # a successful response. Match server parser diagnostics, not any error.
        with pytest.raises(MilvusException, match=reason) as error:
            client.query(
                name,
                consistency_level="Strong",
                filter="revision >= 0",
                output_fields=["id"],
                function_chains=[_grep_chain(arguments)],
                limit=10,
                timeout=120,
            )
        self._assert_input_error(error.value, code)
        self._assert_rows(self._query(client, name, limit=10), rows)

    @staticmethod
    def _assert_input_error(error, code):
        assert not isinstance(error, ParamError), "Expected a server rejection, not SDK validation"
        assert error.code == code, error
        assert error.is_input_error, error
        assert not error.retriable, error

    @pytest.mark.tags(CaseLabel.L1)
    @pytest.mark.parametrize("text_type", [DataType.VARCHAR, DataType.TEXT])
    def test_grep_max_count(self, text_type):
        """Max-count caps matching lines per record independently of Query paging."""
        client = self._client()
        name = self._create(client, text_type)
        rows = [
            self._row(0, "skip\ntimeout timeout\ntimeout last"),
            self._row(1, "timeout first\nskip\ntimeout last", 1),
            self._row(2, "skip", 2),
            self._row(3, None, 3),
            self._row(4, "timeout final", 4),
        ]
        self.insert(client, name, rows)
        for option, max_count in [
            ("-m 1", 1),
            ("--max-count=1", 1),
            ("-m 2", 2),
            ("-m 0", 0),
            ("-m +1", 1),
            ("-m+1", 1),
            ("--max-count +1", 1),
            ("--max-count=+1", 1),
            ("-m+0", 0),
            ("-m+0002", 2),
            ("-m=1", 1),
            ("-m=+0", 0),
        ]:
            expected = []
            for row in rows:
                details = _literal_details(row["text"])[:max_count]
                if details:
                    expected.append(dict(row, matches={"items": details}))
            for limit, offset in [(10, 0), (1, 0), (1, 1), (2, 2)]:
                actual = self._query(client, name, arguments=f"{option} -F -e timeout", limit=limit, offset=offset)
                assert list(actual) == expected[offset : offset + limit], (option, limit, offset)
            actual = self._query(client, name, arguments=f"{option} -F -e timeout", export=False, limit=10)
            assert list(actual) == [{key: value for key, value in row.items() if key != "matches"} for row in expected]

    @pytest.mark.tags(CaseLabel.L1)
    @pytest.mark.parametrize("text_type", [DataType.VARCHAR, DataType.TEXT])
    @pytest.mark.parametrize("sealed", [False, True], ids=["growing", "sealed"])
    def test_grep_max_count_zero_skips_regex_compilation(self, text_type, sealed):
        client = self._client()
        name = self._create(client, text_type)
        self.insert(client, name, [self._row(0, "timeout")])
        if sealed:
            self.flush(client, name)
            self.release_collection(client, name)
            self.load_collection(client, name)
        for arguments in [
            '-m 0 -e "["',
            '--max-count=+0 -e "["',
            '-m1 -m0 -C+1 -e "["',
            '-m0 -e "a\nb"',
            '-e "a\nb" --max-count=+0',
            '-Fm1 -e="a\nb" -m=0',
        ]:
            actual = self._query(client, name, arguments=arguments, limit=10, ignore_growing=sealed)
            assert list(actual) == []
        for arguments in ['-e "a\nb"', '-m1 -e "a\nb"', '-m0 -e "a\nb" -m1']:
            with pytest.raises(MilvusException, match="literal LF"):
                client.query(
                    name,
                    filter="revision >= 0",
                    output_fields=["id"],
                    function_chains=[_grep_chain(arguments)],
                    limit=10,
                    ignore_growing=sealed,
                    consistency_level="Strong",
                    timeout=120,
                )
        for arguments in ['-m1 -e "["', '-m0 -m1 -e "["', '-e "["']:
            with pytest.raises(MilvusException, match="invalid regex"):
                client.query(
                    name,
                    filter="revision >= 0",
                    output_fields=["id"],
                    function_chains=[_grep_chain(arguments)],
                    limit=10,
                    ignore_growing=sealed,
                    consistency_level="Strong",
                    timeout=120,
                )

    @pytest.mark.tags(CaseLabel.L1)
    @pytest.mark.parametrize("text_type", [DataType.VARCHAR, DataType.TEXT])
    @pytest.mark.parametrize("phase", ["growing", "sealed", "sealed_ngram"])
    def test_grep_context(self, text_type, phase):
        """Public JSON results, original byte coordinates and document paging."""
        client = self._client()
        name = self._create(client, text_type, num_shards=1)
        # Exceed the default scalar-index build threshold. Put misses before
        # hits so small Query limits cannot accidentally cap candidate rows.
        rows = [self._row(i, "ordinary") for i in range(2048)]
        texts = [
            None,
            "",
            "\n",
            "ordinary\nsame\nordinary",
            "timeout first\nsame\nlast",
            "before\nsame\ntimeout timeout\nsame\nlast",
            "前文\r\n\n超时 timeout\n后文\x00\nsame\nsame\ntimeout last\n尾\n",
            "timeout\nx\ntimeout\nx\ntimeout\nend",
            "timeout\nmiddle\nmiddle\nmiddle\nmiddle\ntimeout",
            "字" * 4096 + "\ntimeout\n尾",
            "only context\n",
        ]
        rows += [self._row(2048 + i, text) for i, text in enumerate(texts)]
        self.insert(client, name, rows)
        sealed = phase != "growing"
        if sealed:
            self.flush(client, name)
            self.release_collection(client, name)
            if phase == "sealed_ngram":
                indexes = client.prepare_index_params()
                indexes.add_index(
                    field_name="text",
                    index_name="text_ngram",
                    index_type="NGRAM",
                    params={"min_gram": 3, "max_gram": 4},
                )
                self.create_index(client, name, indexes, timeout=180)
                deadline = time.monotonic() + 180
                while True:
                    info = client.describe_index(name, "text_ngram", timeout=30)
                    assert info["index_type"] == "NGRAM", info
                    assert info["state"] != "Failed", info
                    if (
                        info["state"] == "Finished"
                        and int(info["indexed_rows"]) == len(rows)
                        and int(info["pending_index_rows"]) == 0
                    ):
                        break
                    assert time.monotonic() < deadline, info
                    time.sleep(0.5)
            self.load_collection(client, name, timeout=180)
        historical = client.query(
            name,
            filter="id >= 0",
            output_fields=["count(*)"],
            consistency_level="Strong",
            ignore_growing=True,
            timeout=120,
        )
        assert historical[0]["count(*)"] == (len(rows) if sealed else 0)

        cases = [
            ("-A 1", 0, 1, None),
            ("-A +1", 0, 1, None),
            ("-B+1", 1, 0, None),
            ("-C+1", 1, 1, None),
            ("-A=1", 0, 1, None),
            ("-B=+1", 1, 0, None),
            ("-C=1", 1, 1, None),
            ("--after-context=+2 --before-context +1", 1, 2, None),
            ("--context=+2 -A+0", 2, 0, None),
            ("--after-context=2", 0, 2, None),
            ("-B1", 1, 0, None),
            ("--before-context 2", 2, 0, None),
            ("-C 2", 2, 2, None),
            ("--context=1", 1, 1, None),
            ("-FC1", 1, 1, None),
            ("-C0", 0, 0, None),
            ("-A0 -C2", 2, 0, None),
            ("-C2 -A0", 2, 0, None),
            ("-B0 -C2", 0, 2, None),
            ("-C2 -B0", 0, 2, None),
            ("-A1 -A2 -B1 -C3 -C1", 1, 2, None),
            ("-m1 -C2", 2, 2, 1),
            ("-C2 -m0", 2, 2, 0),
            ("-C18446744073709551615", 2**64 - 1, 2**64 - 1, None),
        ]
        for options, before, after, max_count in cases:
            expected = []
            for row in rows:
                details = _literal_context_details(row["text"], before, after, max_count)
                if details:
                    expected.append(dict(row, matches={"items": details}))
            for limit, offset in [(None, 0), (1, 0), (2, 1)]:
                actual = self._query(
                    client,
                    name,
                    arguments=f"{options} -F -e timeout",
                    limit=limit,
                    offset=offset,
                    ignore_growing=sealed,
                )
                page = expected[offset:] if limit is None else expected[offset : offset + limit]
                assert list(actual) == page, (phase, options, limit, offset)

        # Hiding the detail column must not alter the selected documents.
        expected = [row for row in rows if _literal_details(row["text"])][1:3]
        actual = self._query(
            client, name, arguments="-C2 -F -e timeout", export=False, limit=2, offset=1, ignore_growing=sealed
        )
        assert list(actual) == expected
        # An actual zero-width match has a span; it is not a context line.
        actual = self._query(
            client,
            name,
            arguments="-C2 -e '^$'",
            filter="id == 2050",
            output_fields=["id"],
            limit=1,
            ignore_growing=sealed,
        )
        assert list(actual) == [
            {
                "id": 2050,
                "matches": {
                    "items": [
                        {
                            "type": "match",
                            "text": "\n",
                            "line_number": 1,
                            "absolute_offset": 0,
                            "starts": [0],
                            "ends": [0],
                        }
                    ]
                },
            }
        ]

    @pytest.mark.tags(CaseLabel.L1)
    @pytest.mark.parametrize("text_type", [DataType.VARCHAR, DataType.TEXT])
    def test_grep_matching_semantics(self, text_type):
        """Explicit expectations avoid Python/Rust regex semantic differences."""
        client = self._client()
        name = self._create(client, text_type)
        cases = [
            (r'-e "\d+"', "id=42 code=7", [3, 11], [5, 12]),
            ("-e timeout -e warning", "timeout warning", [0, 8], [7, 15]),
            ("-i -e timeout", "TIMEOUT timeout", [0, 8], [7, 15]),
            ("-i -s -e timeout", "TIMEOUT timeout", [8], [15]),
            ("-s -i -e timeout", "TIMEOUT timeout", [0, 8], [7, 15]),
            ("-w -e foo", "foo food seafood", [0], [3]),
            ("-x -e foo", "foo", [0], [3]),
            ("-x -e foo", "foo food", [], []),
            ("-F -e 'foo.bar'", "foo.bar fooXbar", [0], [7]),
            (r"""-F -e 'a\b "c"' """, 'a\\b "c"', [0], [7]),
            (r'-e "\bfoo\b"', "food foo", [5], [8]),
            ("--ignore-case --regexp=timeout", "TIMEOUT", [0], [7]),
        ]
        rows = [self._row(i, text, i) for i, (_, text, _, _) in enumerate(cases)]
        self.insert(client, name, rows)
        for i, (arguments, text, starts, ends) in enumerate(cases):
            actual = self._query(
                client,
                name,
                arguments=arguments,
                filter=f"revision == {i}",
                output_fields=["id"],
                limit=10,
            )
            expected = (
                [
                    {
                        "id": i,
                        "matches": {
                            "items": [
                                {
                                    "type": "match",
                                    "text": text,
                                    "line_number": 1,
                                    "absolute_offset": 0,
                                    "starts": starts,
                                    "ends": ends,
                                }
                            ]
                        },
                    }
                ]
                if starts
                else []
            )
            if list(actual) != expected:
                ordinary = client.query(
                    name,
                    filter=f"revision == {i}",
                    output_fields=["id", "text"],
                    consistency_level="Strong",
                    timeout=120,
                )
                pytest.fail(
                    f"arguments={arguments!r}, expected={expected!r}, "
                    f"actual={list(actual)!r}, ordinary={list(ordinary)!r}"
                )

    @pytest.mark.tags(CaseLabel.L1)
    @pytest.mark.parametrize("text_type", [DataType.VARCHAR, DataType.TEXT])
    def test_grep_empty_and_zero_width_patterns(self, text_type):
        client = self._client()
        name = self._create(client, text_type)
        texts = [None, "", "\n", "é中\n", "\n\n", "x\r\n"]
        self.insert(client, name, [self._row(i, text) for i, text in enumerate(texts)])
        empty_line = {
            "type": "match",
            "text": "\n",
            "line_number": 1,
            "absolute_offset": 0,
            "starts": [0],
            "ends": [0],
        }
        second_empty_line = dict(empty_line, line_number=2, absolute_offset=1)
        blank = [
            {"id": 2, "matches": {"items": [empty_line]}},
            {"id": 4, "matches": {"items": [empty_line, second_empty_line]}},
        ]
        empty_pattern = [
            blank[0],
            {
                "id": 3,
                "matches": {
                    "items": [
                        {
                            "type": "match",
                            "text": "é中\n",
                            "line_number": 1,
                            "absolute_offset": 0,
                            "starts": list(range(6)),
                            "ends": list(range(6)),
                        }
                    ]
                },
            },
            blank[1],
            {
                "id": 5,
                "matches": {
                    "items": [
                        {
                            "type": "match",
                            "text": "x\r\n",
                            "line_number": 1,
                            "absolute_offset": 0,
                            "starts": [0, 1, 2],
                            "ends": [0, 1, 2],
                        }
                    ]
                },
            },
        ]
        for arguments, expected in [('-e ""', empty_pattern), ('-e "^$"', blank)]:
            actual = self._query(client, name, arguments=arguments, output_fields=["id"], limit=10)
            assert list(actual) == expected, (arguments, actual)

    @pytest.mark.tags(CaseLabel.L1)
    @pytest.mark.parametrize("text_type", [DataType.VARCHAR, DataType.TEXT])
    def test_grep_line_local_anchor_and_eof_spans(self, text_type):
        client = self._client()
        name = self._create(client, text_type)
        texts = ["ab", "ab\n", "prefix\nerror\nlast\n", "prefix\nerror"]
        self.insert(client, name, [self._row(i, text) for i, text in enumerate(texts)])
        for pk, arguments, content, line_number, line_offset, starts, ends in [
            (0, '-e ""', "ab", 1, 0, [0, 1, 2], [0, 1, 2]),
            (1, '-e ""', "ab\n", 1, 0, [0, 1, 2], [0, 1, 2]),
            (0, '-e "$"', "ab", 1, 0, [2], [2]),
            (2, r'-e "\Aerror"', "error\n", 2, 7, [0], [5]),
            (3, r'-e "\Aerror"', "error", 2, 7, [0], [5]),
        ]:
            result = self._query(
                client, name, filter=f"id == {pk}", arguments=arguments, output_fields=["id"], limit=10
            )
            assert list(result) == [
                {
                    "id": pk,
                    "matches": {
                        "items": [
                            {
                                "type": "match",
                                "text": content,
                                "line_number": line_number,
                                "absolute_offset": line_offset,
                                "starts": starts,
                                "ends": ends,
                            }
                        ]
                    },
                }
            ]

    @pytest.mark.tags(CaseLabel.L1)
    @pytest.mark.parametrize("text_type", [DataType.VARCHAR, DataType.TEXT])
    def test_grep_byte_mode_spans(self, text_type):
        client = self._client()
        name = self._create(client, text_type)
        self.insert(client, name, [self._row(0, "é中a"), self._row(1, "before\né中a\nafter")])
        hit = {"type": "match", "text": "é中a", "line_number": 1, "absolute_offset": 0, "starts": [1], "ends": [2]}
        for context in [0, 1]:
            middle = [dict(hit, text="é中a\n", line_number=2, absolute_offset=7)]
            if context:
                middle = [
                    {
                        "type": "context",
                        "text": "before\n",
                        "line_number": 1,
                        "absolute_offset": 0,
                        "starts": [],
                        "ends": [],
                    },
                    *middle,
                    {
                        "type": "context",
                        "text": "after",
                        "line_number": 3,
                        "absolute_offset": 14,
                        "starts": [],
                        "ends": [],
                    },
                ]
            expected = [{"id": 0, "matches": {"items": [hit]}}, {"id": 1, "matches": {"items": middle}}]
            actual = self._query(
                client, name, arguments=rf'-C{context} -e "(?-u:\xA9)"', output_fields=["id"], limit=10
            )
            assert list(actual) == expected

    @pytest.mark.tags(CaseLabel.L1)
    @pytest.mark.parametrize("text_type", [DataType.VARCHAR, DataType.TEXT])
    def test_grep_sparse_matches_and_paging(self, text_type):
        """Sparse matches must page correctly regardless of internal data layout."""
        client = self._client()
        name = self._create(client, text_type)
        hits = {128, 255, 256, 383, 384}
        rows = [
            self._row(i, f"timeout row-{i}" if i in hits else (None if i % 7 == 0 else "skip"), i) for i in range(388)
        ]
        self.insert(client, name, rows)
        for limit, offset in [(1, 0), (2, 1), (3, 2), (10, 0)]:
            actual = self._query(client, name, limit=limit, offset=offset)
            self._assert_rows(actual, rows, limit=limit, offset=offset)

    @pytest.mark.tags(CaseLabel.L1)
    def test_grep_large_text_and_projection(self):
        """Check large TEXT values and projections through the public Query API."""
        text_size = 65536
        client = self._client()
        name = self._create(client, DataType.TEXT)
        rows = [
            self._row(0, None),
            self._row(1, "timeout short text", 1),
            self._row(2, "x" * (text_size + 1024) + "\n超时 timeout at end", 2),
            self._row(3, "timeout first\n" + "y" * (text_size + 2048) + "\ntimeout last", 3),
            self._row(4, "z" * (text_size + 4096), 4),
        ]
        self.insert(client, name, rows)
        self._assert_rows(self._query(client, name, limit=10), rows)
        for fields in [["id"], ["id", "revision", "note"]]:
            for export in [False, True]:
                actual = self._query(client, name, output_fields=fields, export=export, limit=2, offset=1)
                expected = []
                for row in rows[2:4]:
                    value = {field: row[field] for field in fields}
                    if export:
                        value["matches"] = {"items": _literal_details(row["text"])}
                    expected.append(value)
                assert list(actual) == expected

    @pytest.mark.tags(CaseLabel.L2)
    def test_grep_invalid_fields_and_chains(self):
        client = self._client()
        name = self._create(client)
        rows = [self._row(1, "timeout")]
        self.insert(client, name, rows)
        cases = []
        for field in ["missing", "revision", "numbers", "vector"]:
            chain = FunctionChain(FunctionChainStage.QUERY_SCAN, name="scan", output_columns=["matches"])
            cases.append(
                (chain.grep(field, arguments="-e timeout"), "invalid grep input|must be a VarChar, Text or JSON field")
            )
        for output in ["id", "text", "$id"]:
            cases.append((_grep_chain(output=output), "conflicts|overwrite|invalid grep (field|output) name"))
        cases.append((_grep_chain().grep("text", arguments="-e timeout", output="second"), "exactly one grep"))
        unknown_export = FunctionChain(FunctionChainStage.QUERY_SCAN, name="scan", output_columns=["missing"])
        cases.append((unknown_export.grep("text", arguments="-e timeout"), "not produced"))
        for chain, reason in cases:
            with pytest.raises(MilvusException, match=reason) as error:
                client.query(
                    name,
                    filter="revision >= 0",
                    output_fields=["id"],
                    function_chains=chain,
                    limit=10,
                    timeout=120,
                    consistency_level="Strong",
                )
            self._assert_input_error(error.value, 1100)
        self._assert_rows(self._query(client, name, limit=10), rows)

    @pytest.mark.tags(CaseLabel.L2)
    def test_grep_unsupported_query_combinations(self):
        client = self._client()
        name = self._create(client)
        rows = [self._row(1, "timeout")]
        self.insert(client, name, rows)
        with pytest.raises(MilvusException, match="do not support count") as error:
            client.query(
                name,
                filter="revision >= 0",
                output_fields=["count(*)"],
                function_chains=_grep_chain(),
                timeout=120,
                consistency_level="Strong",
            )
        self._assert_input_error(error.value, 1100)
        with pytest.raises(MilvusException, match="iterator") as error:
            iterator = client.query_iterator(
                name,
                consistency_level="Strong",
                filter="revision >= 0",
                output_fields=["id"],
                function_chains=_grep_chain(),
                batch_size=1,
                timeout=120,
            )
            try:
                iterator.next()
            finally:
                iterator.close()
        self._assert_input_error(error.value, 1100)
        # These are deliberately SDK checks, distinct from server Status errors.
        for chains, reason in [
            ([_grep_chain(), _grep_chain()], "at most one"),
            ([FunctionChain(FunctionChainStage.QUERY_SCAN)], "at least one op"),
            ([FunctionChain(FunctionChainStage.L0_RERANK)], "require QUERY_SCAN"),
        ]:
            with pytest.raises(ParamError, match=reason):
                client.query(
                    name,
                    filter="revision >= 0",
                    output_fields=["id"],
                    function_chains=chains,
                    limit=10,
                    timeout=120,
                    consistency_level="Strong",
                )
        self._assert_rows(self._query(client, name, limit=10), rows)

    @pytest.mark.tags(CaseLabel.L1)
    def test_grep_partitions_and_scalar_filter(self):
        client = self._client()
        name = self._create(client)
        parts = ["grep_left", "grep_right"]
        by_partition = {}
        for part_index, partition in enumerate(parts):
            self.create_partition(client, name, partition)
            rows = [
                self._row(i, f"timeout partition-{partition}" if i % 3 else "skip", i) for i in range(part_index, 32, 2)
            ]
            by_partition[partition] = rows
            self.insert(client, name, rows, partition_name=partition)
        for partitions in [[parts[0]], [parts[1]], parts]:
            selected = [row for partition in partitions for row in by_partition[partition] if row["revision"] >= 10]
            result = self._query(
                client,
                name,
                partition_names=partitions,
                filter="revision >= {lower}",
                filter_params={"lower": 10},
                limit=4,
                offset=1,
            )
            self._assert_rows(result, selected, limit=4, offset=1)
        # Exercise the public convenience API with the same projection and paging.
        result = client.grep(
            name,
            "text",
            "-F -e timeout",
            filter="revision >= 10",
            output_fields=self.output_fields,
            partition_names=[parts[0]],
            match_field="hits",
            limit=4,
            offset=1,
            consistency_level="Strong",
            timeout=120,
        )
        self._assert_rows(
            result, [row for row in by_partition[parts[0]] if row["revision"] >= 10], limit=4, offset=1, output="hits"
        )

    def _create_json(self, client, dynamic=True):
        name = cf.gen_unique_str("grep_json")
        schema = client.create_schema(auto_id=False, enable_dynamic_field=dynamic)
        schema.add_field("id", DataType.INT64, is_primary=True)
        schema.add_field("revision", DataType.INT64)
        schema.add_field("payload", DataType.JSON, nullable=True)
        schema.add_field("vector", DataType.FLOAT_VECTOR, dim=2)
        index = client.prepare_index_params()
        index.add_index(field_name="vector", index_type="FLAT", metric_type="L2")
        self.create_collection(client, name, schema=schema, index_params=index, consistency_level="Strong")
        return name

    @pytest.mark.tags(CaseLabel.L1)
    @pytest.mark.parametrize("phase", ["growing", "sealed"])
    def test_grep_json_document_and_path(self, phase):
        client = self._client()
        name = self._create_json(client)

        def row(pk, payload, **dynamic):
            return {"id": pk, "revision": pk, "payload": payload, "vector": [1.0, 0.0], **dynamic}

        reference = {"error_code": 500, "message": "ok\nerror"}
        rows = [
            row(1, reference, message="ok"),
            row(2, {"message": "ok"}, error_code=200, message="ok"),
            row(3, None, log={"message": "meta\nerror"}, **{"0": "zero error"}),
            row(4, {"events": [{"msg": "事件 error"}]}, events=[{"msg": "ok"}]),
            row(5, {"a/b": {"~events": [{"msg": "escaped error"}]}, "0": "ok"}, **{"a/b": {"~events": []}}),
            row(6, {"message": "超时 error"}, message="ok"),
            row(7, {"message": "ok"}, matches="original value", message="ok\nerror", source="worker"),
        ]
        for pk, value in enumerate([123, None, True, [], {}, ""], start=8):
            rows.append(row(pk, {"message": value}, message=value))
        self.insert(client, name, rows)
        sealed = phase == "sealed"
        if sealed:
            self.flush(client, name)
            self.release_collection(client, name)
            self.load_collection(client, name)

        def check(field, expected, arguments="-F -e error", **kwargs):
            options = {
                "filter": "revision >= 0",
                "output_fields": ["id"],
                "limit": 100,
                "consistency_level": "Strong",
                "ignore_growing": sealed,
                "timeout": 120,
                **kwargs,
            }
            chain = _grep_chain(arguments, field=field)
            assert list(client.query(name, function_chains=[chain], **options)) == expected
            assert list(client.grep(name, field, arguments, match_field="matches", **options)) == expected

        def hit(pk, text):
            return {"id": pk, "matches": {"items": _literal_details(text, "error")}}

        # Literal stored documents keep the escaped newline and include key matches.
        documents = [
            hit(1, r'{"error_code":500,"message":"ok\nerror"}'),
            hit(4, '{"events":[{"msg":"事件 error"}]}'),
            hit(5, '{"a/b":{"~events":[{"msg":"escaped error"}]},"0":"ok"}'),
            hit(6, '{"message":"超时 error"}'),
        ]
        dynamic = [
            hit(2, '{"error_code":200,"message":"ok"}'),
            hit(3, r'{"log":{"message":"meta\nerror"},"0":"zero error"}'),
            hit(7, r'{"matches":"original value","message":"ok\nerror","source":"worker"}'),
        ]
        check("payload", documents)
        check("payload", [{"id": 1, "matches": {"count": 1}}], "-c -F -e error", filter="revision == 1")
        check("payload", [{"id": 1, "matches": {}}], "-l -F -e error", filter="revision == 1")
        messages = [hit(1, "ok\nerror"), hit(6, "超时 error")]
        check('payload["message"]', messages)
        check('payload["message"]', [], "-F -e error_code")
        for field in ['payload["message"]', '$meta["message"]']:
            check(field, [], "-e '^(123|null|true|\\[\\]|\\{\\})$'")
        check("$meta", dynamic)
        check('$meta["log"]["message"]', [hit(3, "meta\nerror")])
        check('payload["events"][0]["msg"]', [hit(4, "事件 error")])
        check('payload["a/b"]["~events"][0]["msg"]', [hit(5, "escaped error")])
        check("$meta[0]", [hit(3, "zero error")])

        check("payload", documents[2:3], filter="revision >= 4", limit=1, offset=1)
        check("$meta", [{**dynamic[1], "payload": None}], filter="revision == 3", output_fields=["id", "payload"])
        # Projecting only message must still search error_code in the full object.
        check("$meta", [{**dynamic[0], "message": "ok"}], filter="revision == 2", output_fields=["id", "message"])
        check('payload["message"]', [{**messages[0], "payload": reference}], limit=1, output_fields=["id", "payload"])
        # The computed column wins over the stored dynamic "matches" key.
        check('$meta["message"]', [{**rows[6], **hit(7, "ok\nerror")}], output_fields=["*"])
        filtered, _ = self.query(
            client,
            name,
            filter="revision >= 0",
            output_fields=["id"],
            limit=100,
            function_chains=[_grep_chain("-F -e error", field="$meta", export=False)],
            consistency_level="Strong",
            ignore_growing=sealed,
        )
        assert list(filtered) == [{"id": 2}, {"id": 3}, {"id": 7}]
        self.delete(client, name, ids=[1])
        check('payload["message"]', messages[1:])

    @pytest.mark.tags(CaseLabel.L2)
    @pytest.mark.parametrize("dynamic", [False, True])
    def test_grep_json_invalid_inputs_and_outputs(self, dynamic):
        client = self._client()
        name = self._create_json(client, dynamic)
        self.insert(client, name, [{"id": 1, "revision": 1, "payload": {"message": "error"}, "vector": [1.0, 0.0]}])
        inputs = ["$meta", '$meta["message"]']
        outputs = []
        if dynamic:
            inputs = [
                "other_key",
                'events[0]["msg"]',
                '(payload["message"])',
                '($meta["message"])',
                'payload[""]',
                '$meta[""]',
                "payload[]",
                'payload["a"] extra',
                "revision[0]",
            ]
            outputs = ["payload", 'payload["other"]', "$meta", '$meta["x"]']
        cases = [(field, "matches") for field in inputs] + [("payload", output) for output in outputs]
        for field, output in cases:
            chain = _grep_chain("-F -e error", field=field, output=output)
            with pytest.raises(MilvusException) as error:
                client.query(
                    name,
                    filter="revision >= 0",
                    output_fields=["id"],
                    function_chains=[chain],
                    limit=10,
                    timeout=120,
                    consistency_level="Strong",
                )
            self._assert_input_error(error.value, 1100)
