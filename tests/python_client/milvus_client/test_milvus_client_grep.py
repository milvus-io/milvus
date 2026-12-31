"""Grep regression and acceptance tests through public PyMilvus APIs.

Case IDs refer to the reviewed Milvus Grep test design.
"""

import hashlib
import io
import json
import os
import random
import re
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from contextlib import nullcontext
from copy import deepcopy
from queue import SimpleQueue
from urllib.parse import urlsplit
from uuid import uuid4

import grpc
import pytest
import requests
from base.client_v2_base import TestMilvusClientV2Base
from common import common_func as cf
from common.common_type import CaseLabel
from common.grep_common import (
    assert_results,
    assert_typed_value,
    basic_rows,
    code_rows,
    context_line,
    detail,
    expected_literal,
    projected_rows,
    semantics_rows,
    source_row,
    sparse_rows,
)
from pymilvus import (
    AnnSearchRequest,
    DataType,
    FunctionChain,
    FunctionChainStage,
    MilvusException,
    RRFRanker,
    StructFieldSchema,
)
from pymilvus.client.prepare import Prepare
from pymilvus.client.types import LoadState
from pymilvus.client.types import SegmentState as ClientSegmentState
from pymilvus.client.utils import check_status
from pymilvus.exceptions import ParamError
from pymilvus.grpc_gen.common_pb2 import SegmentState
from utils.util_log import test_log as log

TIMEOUT = 60
FIELDS = ["id", "content", "repo", "path", "revision"]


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
        rows.extend([row(14, {"a": "hit"}), row(15, {'a"b': "hit"})])
        rows.append(row(16, {"message": "前\né hit hit\nhit\nend"}, source="dynamic hit"))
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
        check("payload", documents)
        check("payload", [{"id": 1, "matches": {"count": 1}}], "-c -F -e error", filter="revision == 1")
        check("payload", [{"id": 1, "matches": {}}], "-l -F -e error", filter="revision == 1")
        messages = [hit(1, "ok\nerror"), hit(6, "超时 error")]
        check('payload["message"]', messages)
        check('payload["message"]', [], "-F -e error_code")
        check('payload["message"]', [], "-e '^(123|null|true|\\[\\]|\\{\\})$'")
        check("payload['a\":']", [], "-F -e hit")
        check("payload['a\"b']", [{"id": 15, "matches": {"items": _literal_details("hit", "hit")}}], "-F -e hit")
        check('payload["events"][0]["msg"]', [hit(4, "事件 error")])
        check('payload["a/b"]["~events"][0]["msg"]', [hit(5, "escaped error")])

        # Stored JSON escapes each LF. Path matches use the decoded UTF-8 byte offsets.
        path = 'payload["message"]'
        for field, positions in [("payload", [(1, 20), (1, 24), (1, 29)]), (path, [(2, 7), (2, 11), (3, 15)])]:
            items = [detail("hit", line, offset, [(0, 3)]) for line, offset in positions]
            check(
                field,
                [{"id": 16, "source": "dynamic hit", "matches": {"items": items}}],
                "-o -M3 -e hit",
                filter="id == 16",
                output_fields=["id", "source"],
            )
            omitted = [detail("", line, offset, []) for line, offset in positions]
            check(field, [{"id": 16, "matches": {"items": omitted}}], "-oM2 -e hit", filter="id == 16")

        # Dynamic keys can be projected alongside matches, but cannot be Grep inputs.
        with pytest.raises(MilvusException) as error:
            chain = _grep_chain("-oM3 -e hit", field='$meta["source"]')
            client.query(name, filter="id == 16", limit=1, function_chains=[chain])
        self._assert_input_error(error.value, 1100)

        check("payload", [{"id": 16, "matches": {"items": [detail("", 1, 0, [])]}}], "-M3 -e hit", filter="id == 16")
        context = [
            context_line("前\n", 1, 0),
            detail("hit", 2, 7, [(0, 3)]),
            detail("hit", 2, 11, [(0, 3)]),
            detail("hit", 3, 15, [(0, 3)]),
            context_line("end", 4, 19),
        ]
        check(path, [{"id": 16, "matches": {"items": context}}], "-o -C 1 -e hit", filter="id == 16")
        for flags, summary in [
            ("-c", {"count": 2}),
            ("-co", {"count": 3}),
            ("-co -m 1", {"count": 2}),
            ("-co -M 1", {"count": 3}),
            ("-l -co", {}),
        ]:
            check(path, [{"id": 16, "matches": summary}], f"{flags} -e hit", filter="id == 16")

        check("payload", documents[2:3], filter="revision >= 4", limit=1, offset=1)
        check('payload["message"]', [{**messages[0], "payload": reference}], limit=1, output_fields=["id", "payload"])
        filtered, _ = self.query(
            client,
            name,
            filter="revision >= 0",
            output_fields=["id"],
            limit=100,
            function_chains=[_grep_chain("-F -e error", field="payload", export=False)],
            consistency_level="Strong",
            ignore_growing=sealed,
        )
        assert list(filtered) == [{"id": 1}, {"id": 4}, {"id": 5}, {"id": 6}]
        self.delete(client, name, ids=[1])
        check('payload["message"]', messages[1:])

    @pytest.mark.tags(CaseLabel.L2)
    @pytest.mark.parametrize("dynamic", [False, True])
    def test_grep_json_invalid_inputs_and_outputs(self, dynamic):
        client = self._client()
        name = self._create_json(client, dynamic)
        self.insert(client, name, [{"id": 1, "revision": 1, "payload": {"message": "error"}, "vector": [1.0, 0.0]}])
        inputs = ["$meta", '$meta["message"]', '$meta["log"]["message"]', "$meta[0]"]
        outputs = []
        if dynamic:
            inputs += [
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


def new_client(db_name=""):
    base = TestMilvusClientV2Base()
    uri, token = base._connection_params()
    client, _ = base.init_milvus_client(uri=uri, token=token or "", db_name=db_name, timeout=TIMEOUT)
    return client


def grep_chain(args, *, text_field="content", match_field="matches"):
    return FunctionChain(
        FunctionChainStage.QUERY_SCAN,
        name="grep",
        output_columns=[match_field],
    ).grep(text_field, arguments=args, output=match_field)


def read_fixture_rows(client, name, *, expected_count, output_fields, ignore_growing=False):
    """Read every fixture row within the same 100-row window used by Grep."""
    batch_size = 100
    # Leave one slot for an unexpected row, even when no rows are expected.
    if expected_count < batch_size:
        return client.query(
            name,
            filter="",
            output_fields=output_fields,
            limit=expected_count + 1,
            consistency_level="Strong",
            ignore_growing=ignore_growing,
            timeout=TIMEOUT,
        )
    iterator = client.query_iterator(
        collection_name=name,
        batch_size=batch_size,
        filter="",
        output_fields=output_fields,
        consistency_level="Strong",
        ignore_growing=ignore_growing,
        timeout=TIMEOUT,
    )
    rows = []
    try:
        while batch := iterator.next():
            rows.extend(batch)
    finally:
        iterator.close()
    return rows


def visible_ids(client, name, *, expected_count, ignore_growing=False):
    rows = read_fixture_rows(
        client, name, expected_count=expected_count, output_fields=["id"], ignore_growing=ignore_growing
    )
    return {row["id"] for row in rows}


def confirm_state(client, name, rows, sealed_ids, *, wait=False):
    """Confirm the segment layout and verify the visible IDs in that layout."""
    expected = {row["id"] for row in rows}
    visible = visible_ids(client, name, expected_count=len(expected))
    assert visible == expected, "Strong visibility barrier did not return the insert ledger"

    def segment_layout():
        sealed = {
            segment.segment_id: segment.num_rows
            for segment in client.list_loaded_segments(name, timeout=TIMEOUT)
            if segment.state == SegmentState.Sealed
        }
        persistent = {segment.segment_id for segment in client.list_persistent_segments(name, timeout=TIMEOUT)}
        return sealed, persistent

    # Even a post-check can see old and new segment IDs during compaction.
    deadline = time.monotonic() + (TIMEOUT if wait else 5)
    while True:
        sealed, persistent = segment_layout()
        sealed_rows = sum(sealed.values())
        if sealed_ids:
            layout_ready = set(sealed) <= persistent and sealed_rows == len(sealed_ids)
        else:
            layout_ready = not persistent and not sealed
        if layout_ready:
            actual_sealed = visible_ids(client, name, expected_count=len(sealed_ids), ignore_growing=True)
            if actual_sealed == sealed_ids:
                log.info(
                    f"Grep state evidence collection={name} visible={len(expected)} sealed={sealed_rows} "
                    f"segments={sorted(sealed.items())}"
                )
                return
            if not wait or time.monotonic() >= deadline:
                # A Query can race a segment replacement. Confirm the same layout.
                confirmed_sealed, confirmed_persistent = segment_layout()
                still_persistent = set(sealed) <= confirmed_persistent
                if not sealed_ids:
                    still_persistent = not confirmed_persistent
                if confirmed_sealed == sealed and still_persistent:
                    pytest.fail(
                        f"Sealed query result mismatch for {name}: expected IDs={sorted(sealed_ids)}, "
                        f"actual IDs={sorted(actual_sealed)}, missing IDs={sorted(sealed_ids - actual_sealed)}, "
                        f"unexpected IDs={sorted(actual_sealed - sealed_ids)}, loaded Sealed segments={sealed}"
                    )
                sealed, persistent = confirmed_sealed, confirmed_persistent
                sealed_rows = sum(sealed.values())

        layout_evidence = f"loaded Sealed segments={sealed}, persistent segment IDs={sorted(persistent)}"
        if len(sealed_ids) < sealed_rows <= len(expected) and set(sealed) <= persistent:
            pytest.skip(
                f"BLOCKED: Growing data was sealed in {name}; expected {len(sealed_ids)} Sealed rows, {layout_evidence}"
            )
        if time.monotonic() >= deadline:
            pytest.fail(
                f"Target segment layout unavailable for {name}; expected {len(sealed_ids)} Sealed rows, {layout_evidence}"
            )
        time.sleep(0.5)


def register_collection_cleanup(request, client, name):
    """Register before creation in case the server creates the collection but the response times out."""

    def cleanup():
        if client.has_collection(collection_name=name, timeout=TIMEOUT):
            client.drop_collection(collection_name=name, timeout=TIMEOUT)

    request.addfinalizer(cleanup)


def prepare_collection(
    client,
    request,
    rows,
    *,
    dtype=DataType.VARCHAR,
    state="growing",
    shards=1,
    complex_fields=False,
    name=None,
    db_name="",
    partition_key=False,
    string_pk=False,
):
    name = name or f"grep_{dtype.name.lower()}_{state}_{uuid4().hex[:12]}"
    schema = client.create_schema(auto_id=False, enable_dynamic_field=complex_fields)
    schema.add_field(
        "id",
        DataType.VARCHAR if string_pk else DataType.INT64,
        is_primary=True,
        **({"max_length": 64} if string_pk else {}),
    )
    schema.add_field("vector", DataType.FLOAT_VECTOR, dim=4)
    schema.add_field("content", dtype, nullable=True, **({"max_length": 65535} if dtype == DataType.VARCHAR else {}))
    for field in ("repo", "path", "revision"):
        schema.add_field(
            field,
            DataType.VARCHAR,
            max_length=256,
            **({"is_partition_key": True} if partition_key and field == "repo" else {}),
        )
    if complex_fields:
        schema.add_field("meta", DataType.JSON)
        schema.add_field("tags", DataType.ARRAY, element_type=DataType.VARCHAR, max_capacity=8, max_length=64)
        schema.add_field("score", DataType.INT64, nullable=True)
        parts = client.create_struct_field_schema()
        parts.add_field("text", DataType.VARCHAR, max_length=64)
        parts.add_field("rank", DataType.INT64)
        schema.add_field("parts", DataType.ARRAY, element_type=DataType.STRUCT, struct_schema=parts, max_capacity=8)
    indexes = client.prepare_index_params()
    indexes.add_index("vector", index_type="FLAT", metric_type="L2")

    def cleanup():
        cleanup_client = new_client(db_name)
        try:
            if cleanup_client.has_collection(name, timeout=TIMEOUT):
                cleanup_client.drop_collection(name, timeout=TIMEOUT)
        finally:
            cleanup_client.close()

    # Register before setup so partial creation/load/insert failures clean up.
    request.addfinalizer(cleanup)
    client.create_collection(
        name,
        schema=schema,
        index_params=indexes,
        shards_num=shards,
        consistency_level="Strong",
        timeout=TIMEOUT,
        **({"num_partitions": 8} if partition_key else {}),
    )
    split = len(rows) // 2 if state == "mixed" else len(rows)
    if rows[:split]:
        client.insert(name, rows[:split], timeout=TIMEOUT)
    sealed_ids = set()
    if state in ("sealed", "mixed"):
        client.flush(name, timeout=TIMEOUT)
        sealed_ids = {row["id"] for row in rows[:split]}
        confirm_state(client, name, rows[:split], sealed_ids, wait=True)
    if rows[split:]:
        client.insert(name, rows[split:], timeout=TIMEOUT)
    confirm_state(client, name, rows, sealed_ids, wait=True)
    return {"name": name, "rows": rows, "sealed_ids": sealed_ids}


@pytest.fixture
def grep_client():
    client = new_client()
    try:
        yield client
    finally:
        client.close()


# Both L0 tests use these two read-only collections. Keep each pair on the same xdist worker.
L0_VARCHAR_PARAMS = [
    pytest.param((DataType.VARCHAR, state), marks=pytest.mark.xdist_group(f"grep_l0_varchar_{state}"))
    for state in ("growing", "sealed")
]


@pytest.fixture(scope="module")
def grep_entry_data(request):
    dtype, state = request.param
    client = new_client()
    try:
        return prepare_collection(client, request, basic_rows(), dtype=dtype, state=state)
    finally:
        client.close()


@pytest.fixture(
    scope="module",
    params=[
        pytest.param((dtype, state), marks=pytest.mark.xdist_group(f"grep_semantic_data_{dtype}_{state}"))
        for dtype in ("VARCHAR", "TEXT")
        for state in ("growing", "sealed")
    ],
    ids=lambda value: "-".join(value),
)
def grep_semantic_data(request):
    client = new_client()
    try:
        dtype, state = request.param
        data = prepare_collection(client, request, semantics_rows(), dtype=DataType[dtype], state=state)
        data["dtype"] = dtype
        data["full_option_matrix"] = (dtype, state) == ("TEXT", "sealed")
        return data
    finally:
        client.close()


@pytest.fixture(scope="module")
def grep_validation_data(request):
    client = new_client()
    try:
        return prepare_collection(client, request, basic_rows())
    finally:
        client.close()


@pytest.fixture(scope="module")
def grep_complex_data(request):
    client = new_client()
    try:
        rows = projected_rows()
        for row in rows:
            row["parts"].append({"text": "tail", "rank": row["id"]})
        return prepare_collection(client, request, rows, complex_fields=True)
    finally:
        client.close()


@pytest.fixture(
    scope="module",
    params=[
        pytest.param(state, marks=pytest.mark.xdist_group(f"grep_projection_data_{state}"))
        for state in ("growing", "sealed")
    ],
)
def grep_projection_data(request):
    client = new_client()
    try:
        # The matching IDs 101 and 202 straddle a nonmatch in both insertion and primary-key order.
        rows = projected_rows(nonmatching_id=150)
        return prepare_collection(client, request, rows, state=request.param, complex_fields=True)
    finally:
        client.close()


class TestMilvusClientGrepValidationIndependent(TestMilvusClientV2Base):
    """When to add tests here: public request validation independent of segment state.

    Fixtures: grep_validation_data for arguments, grep_complex_data for field and chain validation.
    """

    # Fixture ownership avoids the base's global SDK-connection cleanup.
    def setup_method(self, method):
        self._setup_objects()

    def teardown_method(self, method):
        pass

    @pytest.mark.xdist_group("grep_validation_data")
    @pytest.mark.tags(CaseLabel.L1)
    @pytest.mark.parametrize(
        "args,code,reason",
        [
            ("-i", 1101, "requires at least one -e/--regexp pattern"),
            ("-e", 1101, "requires a pattern"),
            ("error", 1100, "positional token"),
            ("-e error app.log", 1100, "positional token"),
            ("rg -e error", 1100, "positional token"),
            ("-v -e error", 1100, "unsupported grep option -v"),
            ("--count=true -e error", 1100, "does not accept a value"),
            ("--files-with-matches=1 -e error", 1100, "does not accept a value"),
            ("--count-matches -e error", 1100, 'unsupported grep option "--count-matches"'),
            ("-n -e error", 1100, "unsupported grep option -n"),
            ("--line-number -e error", 1100, 'unsupported grep option "--line-number"'),
            ("-S -e error", 1100, "unsupported grep option -S"),
            ("--smart-case -e error", 1100, 'unsupported grep option "--smart-case"'),
            ("-M-1 -e error", 1100, "grep max-columns must be an unsigned decimal integer"),
            ("--only-matching=true -e error", 1100, "does not accept a value"),
            ("-c -m 1 -e '['", 2042, "invalid regex"),
            ("-l -m 1 -e '['", 2042, "invalid regex"),
            ("-P -e error", 1100, "unsupported grep option -P"),
            ("-U -e error", 1100, "unsupported grep option -U"),
            ("--multiline -e error", 1100, 'unsupported grep option "--multiline"'),
            ("-C -1 -e error", 1100, "grep context count must be an unsigned decimal integer"),
            ("-B abc -e error", 1100, "grep context count must be an unsigned decimal integer"),
            ("-e error -A", 1101, "grep option -A requires a count"),
            ("--unknown -e error", 1100, 'unsupported grep option "--unknown"'),
            ("--ignore-case=false -e error", 1100, "does not accept a value"),
            ('-e "error', 1100, "unclosed quote"),
            ("-e '['", 2042, "invalid regex"),
            ("-e 'foo\nbar'", 1100, "literal LF"),
            ("-e error\x00", 1100, "must not contain NUL"),
            (r"-e 'foo\nbar'", 2042, "pattern requires a line terminator"),
        ],
    )
    def test_argument_errors_and_recovery(self, grep_client, grep_validation_data, args, code, reason):
        """TC-L1-05.
        target: Invalid requests fail explicitly without poisoning later queries.
        method: Both public entries run each bad argument on nonempty visible data.
        expected: Relevant public error; same client immediately returns valid truth.
        """
        client, data = grep_client, grep_validation_data
        name, rows = data["name"], data["rows"]
        output_fields = ["id", "content", "repo", "path", "revision"]
        expected_grep = expected_literal(rows, "error")
        expected_query = {row["id"]: [] for row in rows}

        for entry in ("baseline", "grep", "query"):
            if entry != "baseline":
                log.info(f"Grep negative arguments={args!r} entry={entry}")
                if entry == "grep":
                    with pytest.raises(MilvusException) as caught:
                        client.grep(
                            collection_name=name,
                            text_field="content",
                            args=args,
                            filter="",
                            output_fields=output_fields,
                            limit=100,
                            offset=0,
                            match_field="matches",
                            consistency_level="Strong",
                            timeout=60,
                        )
                else:
                    chain = FunctionChain(FunctionChainStage.QUERY_SCAN, name="grep", output_columns=["matches"])
                    chain.grep("content", arguments=args, output="matches")
                    with pytest.raises(MilvusException) as caught:
                        client.query(
                            collection_name=name,
                            filter="",
                            output_fields=output_fields,
                            limit=100,
                            offset=0,
                            function_chains=chain,
                            consistency_level="Strong",
                            timeout=60,
                        )
                error = caught.value
                log.info(
                    f"Grep rejection entry={entry} type={type(error).__name__} code={error.code} reason={error.message}"
                )
                assert not isinstance(error, ParamError), error
                assert error.code == code, error
                assert reason in error.message, error

            grep_rows = client.grep(
                collection_name=name,
                text_field="content",
                args="-F -e error",
                filter="",
                output_fields=output_fields,
                limit=100,
                offset=0,
                match_field="matches",
                consistency_level="Strong",
                timeout=60,
            )
            assert_results(grep_rows, rows, expected_grep, output_fields)
            query_rows = client.query(
                collection_name=name,
                filter="",
                output_fields=output_fields,
                limit=100,
                offset=0,
                consistency_level="Strong",
                timeout=60,
            )
            assert_results(query_rows, rows, expected_query, output_fields, match_field=None)

    @pytest.mark.xdist_group("grep_complex_data")
    @pytest.mark.tags(CaseLabel.L1)
    def test_input_fields_output_names_and_chains(self, grep_client, grep_complex_data):
        """TC-L1-06.
        target: Unsupported inputs/names/chains fail without corrupting legal output.
        method: Public builders only, with valid complex-field and Grep baselines.
        expected: Relevant errors; text_hits and ordinary JSON/ARRAY remain intact.
        """
        client, data = grep_client, grep_complex_data
        collection_name, rows = data["name"], data["rows"]
        fields = FIELDS + ["meta", "tags", "parts", "dynamic_text", "score", "vector"]
        ordinary = client.query(
            collection_name=collection_name,
            filter="",
            output_fields=fields,
            limit=100,
            offset=0,
            consistency_level="Strong",
            timeout=60,
        )
        assert_results(ordinary, rows, {row["id"]: [] for row in rows}, fields, match_field=None)
        expected = expected_literal(rows, "error")

        def recovered():
            result = client.grep(
                collection_name=collection_name,
                text_field="content",
                args="-F -e error",
                filter="",
                output_fields=fields,
                limit=100,
                offset=0,
                match_field="text_hits",
                consistency_level="Strong",
                timeout=60,
            )
            return assert_results(result, rows, expected, fields, match_field="text_hits")

        baseline = recovered()
        chain = FunctionChain(FunctionChainStage.QUERY_SCAN, name="grep", output_columns=["text_hits"])
        chain.grep("content", arguments="-F -e error", output="text_hits")
        result = client.query(
            collection_name=collection_name,
            filter="",
            output_fields=fields,
            limit=100,
            offset=0,
            function_chains=chain,
            consistency_level="Strong",
            timeout=60,
        )
        assert assert_results(result, rows, expected, fields, match_field="text_hits") == baseline

        options = dict(
            collection_name=collection_name,
            filter="",
            output_fields=["id", "meta"],
            limit=100,
            consistency_level="Strong",
            timeout=60,
        )
        for field in ("meta", 'meta["text"]'):
            expected_json = []
            for row in rows:
                meta = row["meta"]
                text = json.dumps(meta, separators=(",", ":")) if field == "meta" else meta["text"]
                expected_json.append(
                    {"id": row["id"], "meta": meta, "matches": {"items": _literal_details(text, "error")}}
                )
            chain = grep_chain("-F -e error", text_field=field)
            assert (
                list(client.grep(text_field=field, args="-F -e error", match_field="matches", **options))
                == expected_json
            )
            assert list(client.query(function_chains=chain, **options)) == expected_json

        unsupported_type = "must be a VarChar, Text or JSON field"
        field_cases = [
            ("missing_text", "matches", MilvusException, "invalid grep input"),
            ("dynamic_text", "matches", MilvusException, "invalid grep input"),
            ("id", "matches", MilvusException, unsupported_type),
            ("tags", "matches", MilvusException, unsupported_type),
            ("vector", "matches", MilvusException, unsupported_type),
            ("tags[0]", "matches", MilvusException, "must be a JSON path"),
            ("parts[text]", "matches", MilvusException, unsupported_type),
            ("content", "content", MilvusException, "must not overwrite its input field"),
            ("content", "id", MilvusException, "conflicts with a schema field"),
            ("content", "parts", MilvusException, 'grep output "parts" conflicts with a schema field'),
            ("content", "RowID", MilvusException, "conflicts with a schema field"),
            ("content", "Timestamp", MilvusException, "conflicts with a schema field"),
            ("content", "_original_idx", ParamError, "output_columns contains reserved name"),
        ]
        for text_field, match_field, error_type, reason in field_cases:
            for entry in ("grep", "query"):
                log.info(f"Grep field rejection entry={entry} input={text_field!r} output={match_field!r}")
                with pytest.raises(error_type, match=reason) as caught:
                    if entry == "grep":
                        client.grep(
                            collection_name=collection_name,
                            text_field=text_field,
                            args="-F -e error",
                            filter="",
                            output_fields=["id"],
                            limit=100,
                            offset=0,
                            match_field=match_field,
                            consistency_level="Strong",
                            timeout=60,
                        )
                    else:
                        chain = FunctionChain(FunctionChainStage.QUERY_SCAN, name="grep", output_columns=[match_field])
                        chain.grep(text_field, arguments="-F -e error", output=match_field)
                        client.query(
                            collection_name=collection_name,
                            filter="",
                            output_fields=["id"],
                            limit=100,
                            offset=0,
                            function_chains=chain,
                            consistency_level="Strong",
                            timeout=60,
                        )
                error = caught.value
                assert type(error) is error_type, error
                if error_type is MilvusException:
                    assert error.code == 1100, error
                log.info(
                    f"Grep rejection entry={entry} type={type(error).__name__} code={error.code} reason={error.message}"
                )
                recovered()

        chain_cases = [
            (
                "duplicate outputs",
                lambda: FunctionChain(
                    FunctionChainStage.QUERY_SCAN, name="grep", output_columns=["matches", "matches"]
                ).grep("content", arguments="-e error", output="matches"),
                ParamError,
                "output_columns must be unique",
            ),
            (
                "unproduced output",
                lambda: FunctionChain(FunctionChainStage.QUERY_SCAN, name="grep", output_columns=["not_produced"]).grep(
                    "content", arguments="-e error", output="matches"
                ),
                MilvusException,
                'output "not_produced" is not produced',
            ),
            (
                "unnamed export",
                lambda: FunctionChain(FunctionChainStage.QUERY_SCAN, output_columns=["matches"]).grep(
                    "content", arguments="-e error", output="matches"
                ),
                ParamError,
                "output_columns requires a named QUERY_SCAN function chain",
            ),
            (
                "multiple chains",
                lambda: [grep_chain("-e error"), grep_chain("-e error", match_field="second")],
                ParamError,
                "query supports at most one QUERY_SCAN function chain",
            ),
            (
                "multiple Grep operations",
                lambda: grep_chain("-e error").grep("content", arguments="-e error", output="second"),
                MilvusException,
                "QueryScan requires exactly one grep operator",
            ),
            (
                "Grep followed by limit",
                lambda: grep_chain("-e error").limit(1),
                MilvusException,
                "QueryScan requires exactly one grep operator",
            ),
            (
                "wrong stage",
                lambda: FunctionChain(FunctionChainStage.L2_RERANK).grep(
                    "content", arguments="-e error", output="matches"
                ),
                ParamError,
                "grep requires QUERY_SCAN stage",
            ),
        ]
        for label, build, error_type, reason in chain_cases:
            log.info(f"Grep chain rejection case={label}")
            with pytest.raises(error_type, match=reason) as caught:
                client.query(
                    collection_name=collection_name,
                    filter="",
                    output_fields=["id"],
                    limit=100,
                    offset=0,
                    function_chains=build(),
                    consistency_level="Strong",
                    timeout=60,
                )
            error = caught.value
            assert type(error) is error_type, error
            if error_type is MilvusException:
                assert error.code == 1100, error
            log.info(
                f"Grep rejection case={label} type={type(error).__name__} code={error.code} reason={error.message}"
            )
            recovered()

    @pytest.mark.xdist_group("grep_complex_data")
    @pytest.mark.tags(CaseLabel.L1)
    def test_query_combination_boundaries(self, grep_client, grep_complex_data):
        """TC-L1-07.
        target: Grep rejects unsupported Query combinations instead of ignoring them.
        method: Establish each ordinary operation's result before adding the chain.
        expected: Query and Search errors identify the unsupported combination; Hybrid Search identifies the chain stage.
        """
        client, data = grep_client, grep_complex_data
        name, rows = data["name"], data["rows"]
        ids = {101, 202, 303}
        grep_rows = client.grep(
            collection_name=name,
            text_field="content",
            args="-F -e error",
            filter="id >= 0",
            output_fields=FIELDS,
            limit=100,
            offset=0,
            match_field="matches",
            consistency_level="Strong",
            timeout=60,
        )
        assert_results(grep_rows, rows, expected_literal(rows, "error"), FIELDS)

        chain = FunctionChain(FunctionChainStage.QUERY_SCAN, name="grep", output_columns=["matches"])
        chain.grep("content", arguments="-F -e error", output="matches")
        cases = [
            ("count", {"output_fields": ["count(*)"], "limit": None}, [{"count(*)": 3}]),
            ("sum", {"output_fields": ["sum(id)"], "limit": None}, [{"sum(id)": 606}]),
            # count(*) alone can trigger the aggregation rejection, so also test grouping without it.
            (
                "group by",
                {"output_fields": ["repo"], "group_by_fields": ["repo"], "limit": 100},
                [{"repo": "a"}, {"repo": "b"}],
            ),
            (
                "group by",
                {"output_fields": ["repo", "count(*)"], "group_by_fields": ["repo"], "limit": 100},
                [{"repo": "a", "count(*)": 2}, {"repo": "b", "count(*)": 1}],
            ),
            (
                "order by",
                {"output_fields": ["id"], "order_by_fields": [{"field": "id", "order": "desc"}], "limit": 100},
                [{"id": 303}, {"id": 202}, {"id": 101}],
            ),
        ]
        # The list of unsupported operations can grow. Check the operation under test.
        chain_error = r"Query chains do not support .*\b{}\b"
        for label, parameters, expected in cases:
            operation = "aggregation" if label == "sum" else label.replace(" ", "-")
            expected_error = chain_error.format(operation)
            options = {"filter": "id >= 0", **parameters}
            for phase in ("baseline", "grep", "after grep", "query chain", "after query chain"):
                log.info(f"Grep combination case={label} phase={phase} options={options}")
                if phase == "grep":
                    with pytest.raises(MilvusException, match=expected_error) as caught:
                        client.grep(
                            collection_name=name,
                            text_field="content",
                            args="-F -e error",
                            offset=0,
                            match_field="matches",
                            consistency_level="Strong",
                            timeout=60,
                            **options,
                        )
                    assert type(caught.value) is MilvusException and caught.value.code == 1100, caught.value
                elif phase == "query chain":
                    with pytest.raises(MilvusException, match=expected_error) as caught:
                        client.query(
                            collection_name=name,
                            offset=0,
                            function_chains=chain,
                            consistency_level="Strong",
                            timeout=60,
                            **options,
                        )
                    assert type(caught.value) is MilvusException and caught.value.code == 1100, caught.value
                else:
                    result = list(
                        client.query(collection_name=name, offset=0, consistency_level="Strong", timeout=60, **options)
                    )
                    if label == "group by":
                        result.sort(key=lambda row: row["repo"])
                    assert result == expected, (label, phase, result)

        for phase in ("baseline", "query chain", "after query chain"):
            log.info(f"Grep combination case=iterator phase={phase}")
            if phase == "query chain":
                iterator = None
                try:
                    with pytest.raises(MilvusException, match=chain_error.format("iterator")) as caught:
                        iterator = client.query_iterator(
                            collection_name=name,
                            filter="id >= 0",
                            output_fields=["id"],
                            batch_size=2,
                            limit=100,
                            function_chains=chain,
                            consistency_level="Strong",
                            timeout=60,
                        )
                        iterator.next()
                    assert type(caught.value) is MilvusException and caught.value.code == 1100, caught.value
                finally:
                    if iterator is not None:
                        iterator.close()
            else:
                iterator = client.query_iterator(
                    collection_name=name,
                    filter="id >= 0",
                    output_fields=["id"],
                    batch_size=2,
                    limit=100,
                    consistency_level="Strong",
                    timeout=60,
                )
                found = []
                try:
                    while batch := iterator.next():
                        found.extend(batch)
                    assert len(found) == len(ids) and {row["id"] for row in found} == ids
                finally:
                    iterator.close()

        # An empty export list lets Search reach its stage validation.
        search_chain = FunctionChain(FunctionChainStage.QUERY_SCAN, name="grep", output_columns=[])
        search_chain.grep("content", arguments="-F -e error", output="matches")
        for phase in ("baseline", "query chain", "after query chain"):
            log.info(f"Grep combination case=search phase={phase}")
            if phase == "query chain":
                with pytest.raises(
                    MilvusException, match="stage .*QueryScan.* is not supported in search request"
                ) as caught:
                    client.search(
                        collection_name=name,
                        data=[rows[0]["vector"]],
                        anns_field="vector",
                        limit=3,
                        search_params={"metric_type": "L2"},
                        function_chains=search_chain,
                        consistency_level="Strong",
                        timeout=60,
                    )
                assert type(caught.value) is MilvusException and caught.value.code == 1100, caught.value
            else:
                found = client.search(
                    collection_name=name,
                    data=[rows[0]["vector"]],
                    anns_field="vector",
                    limit=3,
                    search_params={"metric_type": "L2"},
                    consistency_level="Strong",
                    timeout=60,
                )
                assert len(found) == 1 and len(found[0]) == 3
                assert {hit["id"] for hit in found[0]} == ids

        first_ann = AnnSearchRequest(
            data=[rows[0]["vector"]], anns_field="vector", param={"metric_type": "L2"}, limit=1, filter="id == 101"
        )
        second_ann = AnnSearchRequest(
            data=[rows[0]["vector"]], anns_field="vector", param={"metric_type": "L2"}, limit=1, filter="id == 303"
        )
        baseline = client.hybrid_search(
            collection_name=name,
            reqs=[first_ann, second_ann],
            ranker=RRFRanker(),
            limit=2,
            consistency_level="Strong",
            timeout=60,
        )
        assert len(baseline) == 1
        assert sorted(hit["id"] for hit in baseline[0]) == [101, 303]

        # A top-level chain replaces the ranker. Passing both would test a different SDK error.
        with pytest.raises(ParamError, match="stage .*QueryScan is not supported in hybrid_search"):
            client.hybrid_search(
                collection_name=name,
                reqs=[first_ann, second_ann],
                function_chains=search_chain,
                limit=2,
                consistency_level="Strong",
                timeout=60,
            )

        # Only the second ANN request carries the chain. Proxy should identify sub-search[1].
        second_ann_with_grep = AnnSearchRequest(
            data=[rows[0]["vector"]],
            anns_field="vector",
            param={"metric_type": "L2"},
            limit=1,
            filter="id == 303",
            function_chains=search_chain,
        )
        with pytest.raises(MilvusException) as caught:
            client.hybrid_search(
                collection_name=name,
                reqs=[first_ann, second_ann_with_grep],
                ranker=RRFRanker(),
                limit=2,
                consistency_level="Strong",
                timeout=60,
            )
        assert type(caught.value) is MilvusException and caught.value.code == 1100, caught.value
        assert "sub-search[1] function chains" in caught.value.message
        assert "QueryScan is not supported in search request" in caught.value.message


class GrepBase(TestMilvusClientV2Base):
    """Collections/connections are owned by fixtures, not global base teardown.

    The normal base teardown removes every SDK connection. Avoid closing other
    tests' shared clients and do not perform unrelated role/resource cleanup.
    Client construction still uses the repository base and CLI connection flags.
    """

    def setup_method(self, method):
        self._setup_objects()

    def teardown_method(self, method):
        pass

    def _read_management(self, path, params=None, *, endpoint=None):
        uri, token = self._connection_params()
        if not endpoint:
            parsed = urlsplit(uri)
            host = f"[{parsed.hostname}]" if ":" in parsed.hostname else parsed.hostname
            endpoint = os.getenv("MILVUS_WEBUI_API_URL") or f"{parsed.scheme}://{host}:9091/api/v1"
        response = requests.get(
            f"{endpoint.rstrip('/')}/{path}",
            params=params,
            auth=tuple(token.split(":", 1)) if token and ":" in token else None,
            headers={"X-Milvus-Admin-Request": "true"},
            timeout=10,
        )
        response.raise_for_status()
        return response.json()

    def _config_value(self, request, key):
        coordinator = request.config.getoption("--management-endpoint")
        if coordinator:
            config = self._read_management("management/config/get", {"keys": key}, endpoint=coordinator)
            entry = config["configs"][0]
            assert entry["key"] == key, entry
            if "value" not in entry and entry.get("error") == f"{key}: key not found":
                raise KeyError(key.lower())
            assert "error" not in entry and isinstance(entry.get("value"), str), entry
            return entry["value"]

        # Standard Cluster CI exposes the shared deployment configuration through Proxy.
        config = self._read_management("_cluster/configs")
        canonical = key.lower().replace(".", "")
        value = config[canonical] if canonical in config else config[key.lower()]
        return value.split("[", 1)[0]

    def _grep_argument_budget(self, request):
        raw_budget = self._config_value(request, "function.grep.maxArgumentBytes")
        # The management API reports the stored value. Grep defaults invalid or nonpositive int64 values to 64 KiB.
        digits = raw_budget.removeprefix("+").lstrip("0")
        budget = int(digits) if digits.isascii() and digits.isdecimal() and len(digits) <= 19 else 0
        if not 0 < budget < 2**63:
            budget = 64 * 1024
        log.info(f"Grep argument budget configured={raw_budget!r} effective={budget}")
        return budget


class TestMilvusClientGrepSealedAndGrowing(GrepBase):
    """When to add tests here: public SDK entry points across text types and data states.

    Fixture: grep_entry_data shares the two VARCHAR layouts with TC-L0-01.
    """

    @pytest.mark.tags(CaseLabel.L0)
    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        "grep_entry_data",
        [*L0_VARCHAR_PARAMS, (DataType.TEXT, "growing"), (DataType.TEXT, "sealed")],
        indirect=True,
        ids=lambda value: f"{value[1]}-{value[0].name}",
    )
    async def test_text_types_and_sdk_entries(self, grep_client, grep_entry_data):
        """TC-L0-02.
        target: Both text types and three public SDK entries return decoded matches.
        method: Compare complete projected rows with independent literal truth.
        expected: Twelve type/state/entry combinations agree, including every span.
        """
        client = grep_client
        name, rows = grep_entry_data["name"], grep_entry_data["rows"]
        sealed_ids = grep_entry_data["sealed_ids"]
        confirm_state(client, name, rows, sealed_ids)

        fields = ["id", "path", "revision"]
        expected = expected_literal(rows, "error")
        assert set(expected) == {1, 3, 4, 5, 6, 11, 12}

        grep_rows = client.grep(
            collection_name=name,
            text_field="content",
            args="-F -e error",
            filter="",
            output_fields=fields,
            limit=100,
            offset=0,
            match_field="matches",
            consistency_level="Strong",
            timeout=TIMEOUT,
        )

        chain = FunctionChain(FunctionChainStage.QUERY_SCAN, name="grep", output_columns=["matches"])
        chain.grep("content", arguments="-F -e error", output="matches")
        query_rows = client.query(
            collection_name=name,
            filter="",
            output_fields=fields,
            limit=100,
            offset=0,
            function_chains=chain,
            consistency_level="Strong",
            timeout=TIMEOUT,
        )

        self.init_async_milvus_client()
        async_client = self.async_milvus_client_wrap.async_milvus_client
        try:
            async_rows = await async_client.grep(
                collection_name=name,
                text_field="content",
                args="-F -e error",
                filter="",
                output_fields=fields,
                limit=100,
                offset=0,
                match_field="matches",
                consistency_level="Strong",
                timeout=TIMEOUT,
            )
            async_by_id = assert_results(async_rows, rows, expected, fields)
        finally:
            await async_client.close()

        grep_by_id = assert_results(grep_rows, rows, expected, fields)
        query_by_id = assert_results(query_rows, rows, expected, fields)
        assert grep_by_id == query_by_id == async_by_id
        confirm_state(client, name, rows, sealed_ids)


class TestMilvusClientGrepElementsSealedAndGrowing(GrepBase):
    @pytest.mark.tags(CaseLabel.L1)
    @pytest.mark.parametrize("dtype", [DataType.VARCHAR, DataType.TEXT], ids=["VARCHAR", "TEXT"])
    def test_element_filter_context_paging(self, grep_client, request, dtype):
        """TC-L1-24. Page selected struct elements across Sealed and Growing documents."""
        client = grep_client
        rows = []
        for pk, content, ranks in [
            (10, "quiet", [90, 90, 90, 90]),
            (20, "左\nerr\n尾", [1, 80, 2, 90, 70]),
            (40, "err but no eligible element", [50, 10]),
            (30, "中 err\nend", [60, 50, 80]),
            (50, "quiet too", [80]),
            (60, "err but empty array", []),
        ]:
            row = source_row(pk, content)
            # All element texts contain 'err', including those in the two quiet documents.
            parts = [{"text": f"err-{pk}-{i}", "rank": rank} for i, rank in enumerate(ranks)]
            row.update(parts=parts, meta={}, tags=[], score=None)
            rows.append(row)
        data = prepare_collection(client, request, rows, dtype=dtype, state="mixed", complex_fields=True)
        name = data["name"]
        assert data["sealed_ids"] == {10, 20, 40}
        source = {row["id"]: row for row in rows}
        sealed_hit = detail("err\n", 2, 4, [(0, 3)])
        growing_hit = detail("中 err\n", 1, 0, [(4, 7)])
        matches = {20: {"items": [sealed_hit]}, 30: {"items": [growing_hit]}}
        with_context = {
            20: {"items": [context_line("左\n", 1, 0), sealed_hit, context_line("尾", 3, 8)]},
            30: {"items": [growing_hit, context_line("end", 2, 8)]},
            40: {"items": [detail("err but no eligible element", 1, 0, [(0, 3)])]},
        }
        above_50 = "element_filter(parts, $[rank] > 50)"
        at_least_50 = "element_filter(parts, $[rank] >= 50)"
        full = [(20, 1), (20, 3), (20, 4), (30, 0), (30, 2)]
        for args, limit, offset, expr, ignore_growing, page, hits in [
            ("-e err", 10, 0, above_50, False, full, matches),
            ("-C 1 -e err", 10, 0, above_50, False, full, with_context),
            ("-C 1 -e err", 1, 1, above_50, False, [(20, 3)], with_context),
            ("-C 1 -e err", 2, 2, above_50, False, [(20, 4), (30, 0)], with_context),
            ("-C 1 -e err", 2, 2, above_50, True, [(20, 4)], with_context),
            # Including rank 50 lets the Sealed document 40 fill the slot vacated by Growing document 30.
            ("-C 1 -e err", 2, 2, at_least_50, False, [(20, 4), (30, 0)], with_context),
            ("-C 1 -e err", 2, 2, at_least_50, True, [(20, 4), (40, 0)], with_context),
            ("-C 1 -e err", 2, 4, above_50, False, [(30, 2)], with_context),
            ("-C 1 -e err", 2, 5, above_50, False, [], with_context),
            ("-c -e err -e 尾", 2, 2, above_50, False, [(20, 4), (30, 0)], {20: {"count": 2}, 30: {"count": 1}}),
            ("-l -e err -e 尾", 10, 0, above_50, False, full, {20: {}, 30: {}}),
        ]:
            log.info(f"Grep element page args={args!r} filter={expr} {ignore_growing=} limit={limit} offset={offset}")
            expected = [
                {
                    "id": pk,
                    "offset": i,
                    "content": source[pk]["content"],
                    "parts": source[pk]["parts"],
                    "matches": hits[pk],
                }
                for pk, i in page
            ]
            grep_rows = client.grep(
                collection_name=name,
                text_field="content",
                args=args,
                match_field="matches",
                filter=expr,
                ignore_growing=ignore_growing,
                output_fields=["id", "content", "parts"],
                limit=limit,
                offset=offset,
                consistency_level="Strong",
                timeout=TIMEOUT,
            )
            chain = FunctionChain(FunctionChainStage.QUERY_SCAN, name="grep", output_columns=["matches"])
            chain.grep("content", arguments=args, output="matches")
            query_rows = client.query(
                collection_name=name,
                function_chains=chain,
                filter=expr,
                ignore_growing=ignore_growing,
                output_fields=["id", "content", "parts"],
                limit=limit,
                offset=offset,
                consistency_level="Strong",
                timeout=TIMEOUT,
            )
            # Preserve the server's row order and repeated primary keys when checking a page.
            for entry, result in [("grep", grep_rows), ("query", query_rows)]:
                assert isinstance(result, list), f"{entry}: expected a list, got {type(result).__name__}"
                actual = list(result)
                if ignore_growing and actual != expected:
                    confirm_state(client, name, rows, data["sealed_ids"])
                assert actual == expected, (entry, args, expr, ignore_growing, limit, offset, actual, expected)
                assert_typed_value(actual, expected)
        confirm_state(client, name, rows, data["sealed_ids"])

    @pytest.mark.tags(CaseLabel.L1)
    @pytest.mark.parametrize("dtype", [DataType.VARCHAR, DataType.TEXT], ids=["VARCHAR", "TEXT"])
    def test_element_page_across_shards_and_upsert(self, grep_client, request, dtype):
        """TC-L1-24. Merge elements from two populated shards and verify the page after replacing one document."""
        client = grep_client
        old = source_row(128, "err old\ntail")
        new = source_row(128, "序🙂\n前 err / err\n末")
        control = source_row(255, "ok\nerr stable")
        for row, version, ranks in [
            (old, "v1", [70, 5, 90]),
            (new, "v2", [1, 80, 8, 95, 55]),
            (control, "ctrl", [2, 80, 90]),
        ]:
            row.update(
                parts=[{"text": f"{version}-{i}", "rank": rank} for i, rank in enumerate(ranks)],
                meta={},
                tags=[],
                score=None,
            )

        # With just PK 128 sealed, its channel can be identified without guessing from the PK hash.
        name = prepare_collection(client, request, [old], dtype=dtype, state="sealed", shards=2, complex_fields=True)[
            "name"
        ]
        segments = [s for s in client.list_persistent_segments(name, timeout=TIMEOUT) if s.num_rows > 0]
        assert len(segments) == 1 and segments[0].num_rows == 1 and segments[0].insert_channel, segments
        channel_128 = segments[0].insert_channel

        inserted = client.insert(collection_name=name, data=[control], timeout=TIMEOUT)
        assert inserted["insert_count"] == 1
        client.flush(collection_name=name, timeout=TIMEOUT)
        confirm_state(client, name, [old, control], {128, 255}, wait=True)
        segments = [s for s in client.list_persistent_segments(name, timeout=TIMEOUT) if s.num_rows > 0]
        placement = [(s.insert_channel, s.segment_id, s.num_rows) for s in segments]
        channels = {s.insert_channel for s in segments}
        assert len(segments) == 2 and all(s.num_rows == 1 and s.insert_channel for s in segments), placement
        assert len(channels) == 2 and channel_128 in channels, placement
        (channel_255,) = channels - {channel_128}
        log.info(
            f"Element page collection={name} PK 128 on {channel_128}, PK 255 on {channel_255}, segments={placement}"
        )

        control_hit = detail("err stable", 2, 3, [(0, 3)])
        for stage, doc, hit, ordered_pairs in [
            ("before upsert", old, detail("err old\n", 1, 0, [(0, 3)]), [(128, 0), (128, 2), (255, 1), (255, 2)]),
            (
                "after upsert",
                new,
                detail("前 err / err\n", 2, 8, [(4, 7), (10, 13)]),
                [(128, 1), (128, 3), (128, 4), (255, 1), (255, 2)],
            ),
        ]:
            if stage == "after upsert":
                updated = client.upsert(collection_name=name, data=[new], partial_update=False, timeout=TIMEOUT)
                assert updated["upsert_count"] == 1
            documents = {128: doc, 255: control}
            hits = {128: hit, 255: control_hit}
            # Leave room for stale elements in the full result and cross the shard boundary in the small page.
            for offset, limit in [(0, 8), (1, 3)]:
                expected = [
                    {
                        "id": pk,
                        "offset": i,
                        "parts": documents[pk]["parts"],
                        "content": documents[pk]["content"],
                        "matches": {"items": [hits[pk]]},
                    }
                    for pk, i in ordered_pairs[offset : offset + limit]
                ]
                grep_rows = client.grep(
                    collection_name=name,
                    text_field="content",
                    args="-F -e err",
                    match_field="matches",
                    filter="element_filter(parts, $[rank] > 50)",
                    output_fields=["id", "parts", "content"],
                    offset=offset,
                    limit=limit,
                    consistency_level="Strong",
                    timeout=TIMEOUT,
                )
                actual = list(grep_rows)
                assert actual == expected, (stage, offset, limit, actual, expected)
                assert_typed_value(actual, expected)


class TestMilvusClientGrepSemanticsSealedAndGrowing(GrepBase):
    """When to add tests here: read-only matching, grammar or coordinate contracts.

    Fixture: grep_semantic_data, shared VARCHAR/TEXT collections in both states.
    """

    @pytest.mark.tags(CaseLabel.L1)
    def test_context_line_windows(self, grep_client, grep_semantic_data):
        """TC-L1-25. Check directional windows, overlap, document boundaries and byte offsets."""
        client, data = grep_client, grep_semantic_data
        name, rows = data["name"], data["rows"]
        confirm_state(client, name, rows, data["sealed_ids"])
        # In 601 the two windows share an empty line. In 602 both matches touch a document edge.
        before = context_line("错🙂\n", 1, 0)
        double = detail("err err\n", 2, 8, [(0, 3), (4, 7)])
        blank = context_line("\n", 3, 16)
        single = detail("err\n", 4, 17, [(0, 3)])
        phrase = detail("err err\n", 2, 8, [(0, 7)])
        after = context_line("尾", 5, 21)
        first = detail("err\n", 1, 0, [(0, 3)])
        middle = context_line("中\n", 2, 4)
        last = detail("err", 3, 8, [(0, 3)])

        matches = {601: [double, single], 602: [first, last]}
        leading = {601: [before, double, blank, single], 602: [first, middle, last]}
        trailing = {601: [double, blank, single, after], 602: [first, middle, last]}
        both = {601: [before, double, blank, single, after], 602: [first, middle, last]}
        for args, expected in [
            ("-e err", matches),
            ("-C 0 -e err", matches),
            ("-A 1 -e err", trailing),
            ("-B 1 -e err", leading),
            ("-A 10 -e 'err err'", {601: [phrase, blank, context_line("err\n", 4, 17), after]}),
            ("-B 10 -e 'err err'", {601: [before, phrase]}),
            ("-C 1 -e err", both),
            ("--after-context=1 --before-context=1 -e err", both),
            ("-C 1 -A 0 -e err", leading),
            ("-m 1 -A 1 -e err", {601: [double, blank], 602: [first, middle]}),
            ("-C 2 -e absent", {}),
        ]:
            log.info(f"Grep context args={args!r}")
            grep_rows = client.grep(
                collection_name=name,
                text_field="content",
                args=args,
                match_field="matches",
                filter="id >= 601 and id <= 603",
                output_fields=["id", "content"],
                limit=3,
                offset=0,
                consistency_level="Strong",
                timeout=TIMEOUT,
            )
            chain = FunctionChain(FunctionChainStage.QUERY_SCAN, name="grep", output_columns=["matches"])
            chain.grep("content", arguments=args, output="matches")
            query_rows = client.query(
                collection_name=name,
                function_chains=chain,
                filter="id >= 601 and id <= 603",
                output_fields=["id", "content"],
                limit=3,
                offset=0,
                consistency_level="Strong",
                timeout=TIMEOUT,
            )
            assert_results(grep_rows, rows, expected, ["id", "content"])
            assert_results(query_rows, rows, expected, ["id", "content"])
        confirm_state(client, name, rows, data["sealed_ids"])

    @pytest.mark.tags(CaseLabel.L1)
    def test_grep_max_count_after_context_line_types(self, grep_client, grep_semantic_data):
        """TC-L1-25. After -m 1, check the type and spans of the second error inside the -A 2 window."""
        client, data = grep_client, grep_semantic_data
        name, rows = data["name"], data["rows"]
        confirm_state(client, name, rows, data["sealed_ids"])

        first = detail("error\n", 1, 0, [(0, 5)])
        last = context_line("x", 3, 12)
        # Both patterns return the same three lines. Only the plain pattern marks line 2 as a match.
        for args, second in [
            ("-m 1 -A 2 -e error", detail("error\n", 2, 6, [(0, 5)])),
            (r'-m 1 -A 2 -e "\Aerror"', context_line("error\n", 2, 6)),
        ]:
            result = client.grep(
                collection_name=name,
                text_field="content",
                args=args,
                match_field="matches",
                filter="id == 604",
                output_fields=["id", "content"],
                limit=1,
                offset=0,
                consistency_level="Strong",
                timeout=TIMEOUT,
            )
            log.info(f"Grep after-context collection={name} args={args!r} rows={result!r}")
            assert_results(result, rows, {604: [first, second, last]}, ["id", "content"])

        confirm_state(client, name, rows, data["sealed_ids"])

    @pytest.mark.tags(CaseLabel.L1)
    def test_summary_results_through_both_sdk_entries(self, grep_client, grep_semantic_data):
        """TC-L1-26. Count matching lines or select matching records through both SDK entries."""
        client, data = grep_client, grep_semantic_data
        name = data["name"]
        confirm_state(client, name, data["rows"], data["sealed_ids"])
        # ID 2 only matches timeout. ID 5 matches both patterns on one line. ID 11 has three hits on two lines.
        # The filter also admits an empty string (7), NULL (8), a nonmatch (10) and a CRLF record (12).
        expr = "id in [2, 4, 5, 7, 8, 10, 11, 12]"
        counts = {2: {"count": 1}, 4: {"count": 1}, 5: {"count": 1}, 11: {"count": 2}, 12: {"count": 1}}
        capped = {2: {"count": 1}, 4: {"count": 1}, 5: {"count": 1}, 11: {"count": 1}, 12: {"count": 1}}
        exists = {4: {}, 5: {}, 11: {}, 12: {}}
        for args, expected in [
            ("-c -e error -e timeout", counts),
            ("--count -C 2 -e error -e timeout", counts),
            ("-c -m 1 -e error -e timeout", capped),
            ("-l -e error", exists),
            ("--files-with-matches -A 2 -e error", exists),
            ("-cl -e error", exists),
            ("-lc -e error", exists),
            ("-c -m 0 -e '['", {}),
            ("-l -m 0 -e '['", {}),
            ("-c -e absent", {}),
            ("-l -e absent", {}),
        ]:
            grep_rows = client.grep(
                collection_name=name,
                text_field="content",
                args=args,
                match_field="summary",
                filter=expr,
                output_fields=["id", "revision"],
                limit=20,
                offset=0,
                consistency_level="Strong",
                timeout=TIMEOUT,
            )
            chain = FunctionChain(FunctionChainStage.QUERY_SCAN, name="grep", output_columns=["summary"])
            chain.grep("content", arguments=args, output="summary")
            query_rows = client.query(
                collection_name=name,
                function_chains=chain,
                filter=expr,
                output_fields=["id", "revision"],
                limit=20,
                offset=0,
                consistency_level="Strong",
                timeout=TIMEOUT,
            )
            wanted = [{"id": pk, "revision": f"revision_{pk}", "summary": payload} for pk, payload in expected.items()]
            for entry, result in [("grep", grep_rows), ("query", query_rows)]:
                assert isinstance(result, list), f"{entry}: expected a list, got {type(result).__name__}"
                actual = sorted(result, key=lambda row: row["id"])
                assert actual == wanted, (entry, args, actual, wanted)
                assert_typed_value(actual, wanted)
        confirm_state(client, name, data["rows"], data["sealed_ids"])

    @pytest.mark.tags(CaseLabel.L1)
    def test_matching_parameters_and_combinations(self, grep_client, grep_semantic_data):
        """TC-L1-01, ASCII options and grammar.
        target: Aliases, grouping, repeated patterns and last-wins case flags agree.
        method: Run all spellings on Sealed TEXT and one spelling per option group on every other layout.
        expected: Exact fields and spans, with no duplicate matches for repeated -e.
        """
        client, data = grep_client, grep_semantic_data
        name, rows = data["name"], data["rows"]
        confirm_state(client, name, rows, data["sealed_ids"])
        basic = [row for row in rows if row["id"] < 100]
        literal = expected_literal(basic, "error")
        insensitive = {**literal, **expected_literal(basic, "ERROR")}
        whole_word = {pk: hits for pk, hits in literal.items() if pk != 3}
        whole_line = {4: literal[4], 11: [detail("error", 2, 12, [(0, 5)])]}
        dot = {9: [detail("a.b", 1, 0, [(0, 3)])], 15: [detail("aXb", 1, 0, [(0, 3)])]}
        option_groups = [
            (["-e a.b", "--regexp a.b"], dot),
            (["-F -e a.b", "--fixed-strings --regexp a.b"], {9: dot[9]}),
            (
                [
                    "-i -e error",
                    "--ignore-case --regexp error",
                    "-Fi -e error",
                    "-F -i -e error",
                    "-ieerror",
                    "-s -i -e error",
                ],
                insensitive,
            ),
            (
                [
                    "-s -e error",
                    "--case-sensitive --regexp error",
                    "-i -s -e error",
                    "--regexp=error",
                    "-eerror",
                    "-F -F -e error",
                    "-e error -e error",
                    "-e error --",
                    "-e '(?-u)error'",
                ],
                literal,
            ),
            (["-w -e error", "--word-regexp --regexp error", "-w -w -e error", "-x -w -e error"], whole_word),
            (["-x -e error", "--line-regexp --regexp error", "-x -x -e error", "-w -x -e error"], whole_line),
            (["-F -e 'error timeout'", '-F -e "error timeout"'], expected_literal(basic, "error timeout")),
            (["-F -e error -e a.b"], {**literal, 9: dot[9]}),
        ]
        matrix = []
        for spellings, expected in option_groups:
            # The first spelling exercises the behavior. The others check aliases and equivalent syntax.
            variants = spellings if data["full_option_matrix"] else spellings[:1]
            matrix.extend(("id < 100", args, expected) for args in variants)
        if data["full_option_matrix"]:
            for pk, args, pattern in [
                (501, "-e -C", "-C"),
                (502, r"-F -e 'a\b'", r"a\b"),
                (504, r"-F -e error\ timeout", "error timeout"),
            ]:
                expected = expected_literal(rows, pattern, lambda row: row["id"] == pk)
                matrix.append((f"id == {pk}", args, expected))
        # Ordered alternatives can overlap; reversing order changes the span.
        for args, end in [("-e foo -e foobar", 3), ("-e foobar -e foo", 6)]:
            matrix.append(("id == 503", args, {503: [detail("foobar", 1, 0, [(0, end)])]}))

        for expr, args, expected in matrix:
            log.info(f"Grep arguments={args!r}, filter={expr!r}")
            grep_rows = client.grep(
                collection_name=name,
                text_field="content",
                args=args,
                filter=expr,
                output_fields=FIELDS,
                limit=100,
                offset=0,
                match_field="matches",
                consistency_level="Strong",
                timeout=TIMEOUT,
            )
            chain = FunctionChain(FunctionChainStage.QUERY_SCAN, name="grep", output_columns=["matches"])
            chain.grep("content", arguments=args, output="matches")
            query_rows = client.query(
                collection_name=name,
                filter=expr,
                output_fields=FIELDS,
                limit=100,
                offset=0,
                function_chains=chain,
                consistency_level="Strong",
                timeout=TIMEOUT,
            )
            grep_by_id = assert_results(grep_rows, rows, expected, FIELDS)
            query_by_id = assert_results(query_rows, rows, expected, FIELDS)
            assert grep_by_id == query_by_id
        confirm_state(client, name, rows, data["sealed_ids"])

    @pytest.mark.tags(CaseLabel.L1)
    def test_non_english_case_combinations(self, grep_client, grep_semantic_data):
        """TC-L1-01, Unicode simple folding.
        target: Non-ASCII case handling preserves original text and byte positions.
        method: Check three Unicode examples on every layout and case-flag precedence on Sealed TEXT.
        expected: Both lowercase sigmas match Σ and both hits in É é retain their original byte positions.
        """
        client, data = grep_client, grep_semantic_data
        name, rows = data["name"], data["rows"]
        confirm_state(client, name, rows, data["sealed_ids"])
        ecole = {101: [detail("école", 1, 0, [(0, 6)])]}
        sigma = {102: [detail("σ", 1, 0, [(0, 2)])], 103: [detail("ς", 1, 0, [(0, 2)])]}
        matrix = [
            ("id == 101", "-i -e ÉCOLE", ecole),
            ("id in [102, 103]", "-i -e Σ", sigma),
            ("id == 108", "-i -e é", {108: [detail("É é", 1, 0, [(0, 2), (3, 5)])]}),
        ]
        if data["full_option_matrix"]:
            matrix.extend(
                [
                    ("id == 101", "-s -e ÉCOLE", {}),
                    ("id == 101", "-i -s -e ÉCOLE", {}),
                    ("id == 101", "-s -i -e ÉCOLE", ecole),
                    ("id == 101", "-F -i -e ÉCOLE", ecole),
                    ("id == 101", "-F -s -e ÉCOLE", {}),
                    ("id == 101", "-F -i -s -e ÉCOLE", {}),
                    ("id == 101", "-F -s -i -e ÉCOLE", ecole),
                    ("id in [102, 103]", "-F -i -e Σ", sigma),
                ]
            )

        for expr, args, expected in matrix:
            log.info(f"Grep arguments={args!r}, filter={expr!r}")
            grep_rows = client.grep(
                collection_name=name,
                text_field="content",
                args=args,
                filter=expr,
                output_fields=FIELDS,
                limit=100,
                offset=0,
                match_field="matches",
                consistency_level="Strong",
                timeout=TIMEOUT,
            )
            assert_results(grep_rows, rows, expected, FIELDS)

        # Check the explicit chain once against the same expected row as grep().
        if data["full_option_matrix"]:
            chain = FunctionChain(FunctionChainStage.QUERY_SCAN, name="grep", output_columns=["matches"])
            chain.grep("content", arguments="-i -e ÉCOLE", output="matches")
            query_rows = client.query(
                collection_name=name,
                filter="id == 101",
                output_fields=FIELDS,
                limit=100,
                offset=0,
                function_chains=chain,
                consistency_level="Strong",
                timeout=TIMEOUT,
            )
            assert_results(query_rows, rows, ecole, FIELDS)
        confirm_state(client, name, rows, data["sealed_ids"])

    @pytest.mark.tags(CaseLabel.L1)
    def test_line_numbers_and_byte_positions(self, grep_client, grep_semantic_data):
        """TC-L1-02.
        target: Coordinates retain LF, CR, BOM, NUL, tabs and Unicode distinctions.
        method: Compare fixed expected coordinates and recover spans from line and field bytes.
        expected: Duplicate lines remain separate; line text retains its original terminator.
        """
        client, data = grep_client, grep_semantic_data
        name, rows, sealed_ids = data["name"], data["rows"], data["sealed_ids"]
        confirm_state(client, name, rows, sealed_ids)
        expected = {
            201: [detail("中文 error error\n", 2, 11, [(7, 12), (13, 18)])],
            202: [detail("🙂error e\u0301 error", 1, 0, [(4, 9), (14, 19)])],
            203: [detail("error\n", 1, 0, [(0, 5)]), detail("error", 2, 6, [(0, 5)])],
            204: [detail("error\r\n", 2, 3, [(0, 5)])],
            205: [detail("error then error", 3, 12, [(0, 5), (11, 16)])],
            206: [detail("\ufefferror\x00\terror", 1, 0, [(3, 8), (10, 15)])],
            207: [
                detail("L03 error\n", 3, 2, [(4, 9)]),
                detail("L07 error\n", 7, 15, [(4, 9)]),
                detail("L10 error\n", 10, 27, [(4, 9)]),
            ],
        }
        output_fields = ["id", "content", "repo", "path", "revision"]
        result = client.grep(
            collection_name=name,
            text_field="content",
            args="-F -e error",
            filter="id >= 201 and id <= 207",
            output_fields=output_fields,
            limit=100,
            offset=0,
            match_field="matches",
            consistency_level="Strong",
            timeout=60,
        )
        assert_results(result, rows, expected, output_fields)
        confirm_state(client, name, rows, sealed_ids)

    @pytest.mark.tags(CaseLabel.L1)
    def test_null_empty_lines_and_zero_length_matches(self, grep_client, grep_semantic_data):
        """TC-L1-03.
        target: Empty matches retain their byte offsets on real lines.
        method: Check explicit empty pattern, anchors and mixed a* spans.
        expected: NULL/empty field never match; no extra line is invented at EOF.
        """
        client, data = grep_client, grep_semantic_data
        name, rows, sealed_ids = data["name"], data["rows"], data["sealed_ids"]
        confirm_state(client, name, rows, sealed_ids)

        empty_lines = {
            303: [detail("\n", 1, 0, [(0, 0)])],
            304: [detail("\n", 1, 0, [(0, 0)]), detail("\n", 2, 1, [(0, 0)])],
        }
        all_samples = "id >= 301 and id <= 306"
        cases = [
            (
                '-e ""',
                all_samples,
                {
                    **empty_lines,
                    305: [detail("é中\n", 1, 0, [(i, i) for i in range(6)])],
                    306: [detail("aé", 1, 0, [(i, i) for i in range(4)])],
                },
            ),
            ("-e '^$'", all_samples, empty_lines),
            (
                "-e '^'",
                all_samples,
                {**empty_lines, 305: [detail("é中\n", 1, 0, [(0, 0)])], 306: [detail("aé", 1, 0, [(0, 0)])]},
            ),
            (
                "-e '$'",
                all_samples,
                {**empty_lines, 305: [detail("é中\n", 1, 0, [(5, 5)])], 306: [detail("aé", 1, 0, [(3, 3)])]},
            ),
            ("-e 'a*'", "id == 306", {306: [detail("aé", 1, 0, [(0, 1), (2, 2), (3, 3)])]}),
        ]
        output_fields = ["id", "content", "repo", "path", "revision"]
        for args, expr, expected in cases:
            log.info(f"Grep arguments={args!r}, filter={expr!r}")
            result = client.grep(
                collection_name=name,
                text_field="content",
                args=args,
                filter=expr,
                output_fields=output_fields,
                limit=100,
                offset=0,
                match_field="matches",
                consistency_level="Strong",
                timeout=60,
            )
            assert_results(result, rows, expected, output_fields)
        confirm_state(client, name, rows, sealed_ids)

    @pytest.mark.tags(CaseLabel.L1)
    def test_matching_boundaries_and_regex_filter(self, grep_client, grep_semantic_data):
        r"""TC-L1-04.
        target: Independent fields/lines and RE2 filters retain their own semantics.
        method: Hand-check Grep and =~ separately, then combine both conditions.
        expected: No record concatenation or cross-LF match; Unicode \w differs.
        """
        client, data = grep_client, grep_semantic_data
        name, rows, sealed_ids = data["name"], data["rows"], data["sealed_ids"]
        confirm_state(client, name, rows, sealed_ids)

        error_on_line_two = {403: [detail("ERROR disk", 2, 6, [(0, 5)])]}
        grep_cases = [
            ("-e 'abcdef'", "id in [401, 402]", {}),
            ("-e 'foo'", "id == 404", {404: [detail("foo\n", 1, 0, [(0, 3)])]}),
            ("-e 'bar'", "id == 404", {404: [detail("bar", 2, 4, [(0, 3)])]}),
            ("-e 'foo.*bar'", "id == 404", {}),
            ("-e '(?s)foo.*bar'", "id == 404", {}),
            (r"-e 'foo\sbar'", "id == 404", {}),
            ("-e 'error'", "id == 409", {409: [detail("error\n", 1, 0, [(0, 5)]), detail("error", 2, 6, [(0, 5)])]}),
            ("-e '^ERROR'", "id == 403", error_on_line_two),
            (r"-e '\w+'", "id == 405", {405: [detail("中文", 1, 0, [(0, 6)])]}),
            (r"-e '\berror\b'", "id == 406", {}),
            ("-e '(?i:a)b'", "id in [407, 408]", {407: [detail("Ab", 1, 0, [(0, 2)])]}),
        ]
        candidate_filter = "id in [403, 404, 410, 411]"
        regex_filter = f'{candidate_filter} and content =~ "^hello.*disk$"'
        if data["dtype"] == "VARCHAR":
            grep_cases += [
                (
                    "-e '^ERROR'",
                    candidate_filter,
                    {**error_on_line_two, 410: [detail("ERROR network", 1, 0, [(0, 5)])]},
                ),
                ("-e '^ERROR'", regex_filter, error_on_line_two),
            ]

        output_fields = ["id", "content", "repo", "path", "revision"]
        for args, expr, expected in grep_cases:
            log.info(f"Grep arguments={args!r}, filter={expr!r}")
            result = client.grep(
                collection_name=name,
                text_field="content",
                args=args,
                filter=expr,
                output_fields=output_fields,
                limit=100,
                offset=0,
                match_field="matches",
                consistency_level="Strong",
                timeout=60,
            )
            assert_results(result, rows, expected, output_fields)

        if data["dtype"] == "VARCHAR":
            regex_filter_cases = [
                ('id == 403 and content =~ "^ERROR"', set()),
                ('id == 404 and content =~ "foo.*bar"', {404}),
                (r'id == 405 and content =~ "\\w+"', set()),
                (r'id == 406 and content =~ "\\berror\\b"', {406}),
                ('id in [407, 408] and content =~ "(?i:a)b"', {407}),
                (regex_filter, {403, 411}),
            ]
            for expr, expected_ids in regex_filter_cases:
                log.info(f"Query filter={expr!r}")
                result = client.query(
                    collection_name=name,
                    filter=expr,
                    output_fields=["id"],
                    limit=100,
                    offset=0,
                    consistency_level="Strong",
                    timeout=60,
                )
                assert_results(result, rows, {pk: [] for pk in expected_ids}, ["id"], match_field=None)
        confirm_state(client, name, rows, sealed_ids)


class TestMilvusClientGrepIndependent(GrepBase):
    """When to add tests here: lifecycle, special data or per-case collection state.

    Fixture: TC-L0-01 shares the two VARCHAR layouts with TC-L0-02 and owns its mixed-state data.
    """

    @pytest.mark.tags(CaseLabel.L0)
    @pytest.mark.parametrize(
        "grep_entry_data",
        [*L0_VARCHAR_PARAMS, (DataType.VARCHAR, "mixed")],
        indirect=True,
        ids=lambda value: value[1],
    )
    def test_public_entries_in_data_states(self, grep_client, grep_entry_data):
        """TC-L0-01.
        target: Scan Grep works with growing, sealed and mixed visible data.
        method: Compare grep() and query(function_chains=...) against D0 truth.
        expected: Exact PK set, full fields and byte coordinates in all states.
        """
        client = grep_client
        name, rows = grep_entry_data["name"], grep_entry_data["rows"]
        sealed_ids = grep_entry_data["sealed_ids"]
        confirm_state(client, name, rows, sealed_ids)

        expected = expected_literal(rows, "error")
        assert set(expected) == {1, 3, 4, 5, 6, 11, 12}
        grep_rows = client.grep(
            name,
            text_field="content",
            args="-F -e error",
            filter="",
            output_fields=FIELDS,
            limit=100,
            offset=0,
            match_field="matches",
            consistency_level="Strong",
            timeout=TIMEOUT,
        )
        chain = FunctionChain(FunctionChainStage.QUERY_SCAN, name="grep", output_columns=["matches"])
        chain.grep("content", arguments="-F -e error", output="matches")
        query_rows = client.query(
            name,
            filter="",
            output_fields=FIELDS,
            limit=100,
            offset=0,
            function_chains=chain,
            consistency_level="Strong",
            timeout=TIMEOUT,
        )

        grep_by_id = assert_results(grep_rows, rows, expected, FIELDS)
        query_by_id = assert_results(query_rows, rows, expected, FIELDS)
        assert grep_by_id == query_by_id
        confirm_state(client, name, rows, sealed_ids)

    @pytest.mark.tags(CaseLabel.L0)
    @pytest.mark.parametrize("state", ["growing", "sealed"])
    def test_code_filter_and_filter_params(self, grep_client, request, state):
        """TC-L0-03.
        target: Repo/path filters and template parameters restrict Grep candidates.
        method: Use both entries with and without full-content projection.
        expected: Explicit/template filters yield {103}; no filter yields {101,102,103}.
        """
        client = grep_client
        name = f"grep_l0_03_{state}_{uuid4().hex[:12]}"

        def drop_test_collection():
            if client.has_collection(name, timeout=TIMEOUT):
                client.drop_collection(name, timeout=TIMEOUT)

        request.addfinalizer(drop_test_collection)
        schema = client.create_schema(auto_id=False, enable_dynamic_field=False)
        schema.add_field("id", DataType.INT64, is_primary=True)
        schema.add_field("vector", DataType.FLOAT_VECTOR, dim=4)
        schema.add_field("content", DataType.VARCHAR, max_length=65535, nullable=True)
        schema.add_field("repo", DataType.VARCHAR, max_length=256)
        schema.add_field("path", DataType.VARCHAR, max_length=256)
        schema.add_field("revision", DataType.VARCHAR, max_length=256)
        client.create_collection(name, schema=schema, shards_num=1, consistency_level="Strong", timeout=TIMEOUT)
        indexes = client.prepare_index_params()
        indexes.add_index("vector", index_type="FLAT", metric_type="L2")
        client.create_index(name, index_params=indexes, timeout=TIMEOUT)
        client.load_collection(name, timeout=TIMEOUT)

        rows = code_rows()
        client.insert(name, rows, timeout=TIMEOUT)
        sealed_ids = set()
        if state == "sealed":
            client.flush(name, timeout=TIMEOUT)
            sealed_ids = {row["id"] for row in rows}
        confirm_state(client, name, rows, sealed_ids, wait=True)

        chain = FunctionChain(FunctionChainStage.QUERY_SCAN, name="grep", output_columns=["matches"])
        chain.grep("content", arguments="-F -e 'legacy_call('", output="matches")
        for expr, filter_params, expected_ids in [
            ('repo == "demo" and path like "src/%"', {}, {103}),
            ("", {}, {101, 102, 103}),
            ('repo == {repo} and path like "src/%"', {"repo": "demo"}, {103}),
        ]:
            expected = expected_literal(
                rows,
                "legacy_call(",
                lambda row: not expr or (row["repo"] == "demo" and row["path"].startswith("src/")),
            )
            assert set(expected) == expected_ids
            metadata_fields = ["id", "repo", "path", "revision"]
            for fields in (metadata_fields, [*metadata_fields, "content"]):
                grep_rows = client.grep(
                    collection_name=name,
                    text_field="content",
                    args="-F -e 'legacy_call('",
                    filter=expr,
                    filter_params=filter_params,
                    output_fields=fields,
                    limit=100,
                    offset=0,
                    match_field="matches",
                    consistency_level="Strong",
                    timeout=TIMEOUT,
                )
                query_rows = client.query(
                    collection_name=name,
                    filter=expr,
                    filter_params=filter_params,
                    output_fields=fields,
                    limit=100,
                    offset=0,
                    function_chains=chain,
                    consistency_level="Strong",
                    timeout=TIMEOUT,
                )
                grep_by_id = assert_results(grep_rows, rows, expected, fields)
                query_by_id = assert_results(query_rows, rows, expected, fields)
                assert grep_by_id == query_by_id
        confirm_state(client, name, rows, sealed_ids)

    @pytest.mark.tags(CaseLabel.L0)
    @pytest.mark.parametrize("state", ["growing", "sealed"])
    def test_sparse_hits_and_pagination(self, grep_client, request, state):
        """TC-L0-04.
        target: Query pagination counts matches, not raw candidate records.
        method: Shuffle D1 and test all approved limit/offset pairs via both entries.
        expected: Each page contains the expected primary keys in order, with their own fields and match details.
        """
        client = grep_client
        name = f"grep_l0_04_{state}_{uuid4().hex[:12]}"

        def drop_test_collection():
            if client.has_collection(name, timeout=TIMEOUT):
                client.drop_collection(name, timeout=TIMEOUT)

        request.addfinalizer(drop_test_collection)
        schema = client.create_schema(auto_id=False, enable_dynamic_field=False)
        schema.add_field("id", DataType.INT64, is_primary=True)
        schema.add_field("vector", DataType.FLOAT_VECTOR, dim=4)
        schema.add_field("content", DataType.VARCHAR, max_length=65535, nullable=True)
        schema.add_field("repo", DataType.VARCHAR, max_length=256)
        schema.add_field("path", DataType.VARCHAR, max_length=256)
        schema.add_field("revision", DataType.VARCHAR, max_length=256)
        client.create_collection(name, schema=schema, shards_num=1, consistency_level="Strong", timeout=TIMEOUT)
        indexes = client.prepare_index_params()
        indexes.add_index("vector", index_type="FLAT", metric_type="L2")
        client.create_index(name, index_params=indexes, timeout=TIMEOUT)
        client.load_collection(name, timeout=TIMEOUT)

        rows = sparse_rows()
        client.insert(name, rows, timeout=TIMEOUT)
        sealed_ids = set()
        if state == "sealed":
            client.flush(name, timeout=TIMEOUT)
            sealed_ids = {row["id"] for row in rows}
        confirm_state(client, name, rows, sealed_ids, wait=True)

        expected = expected_literal(rows, "error")
        assert set(expected) == {128, 255, 256, 383, 384}
        chain = FunctionChain(FunctionChainStage.QUERY_SCAN, name="grep", output_columns=["matches"])
        chain.grep("content", arguments="-F -e error", output="matches")
        for limit, offset in [(1, 0), (2, 1), (3, 2), (10, 0), (1, 5)]:
            grep_rows = client.grep(
                collection_name=name,
                text_field="content",
                args="-F -e error",
                filter="",
                output_fields=FIELDS,
                limit=limit,
                offset=offset,
                match_field="matches",
                consistency_level="Strong",
                timeout=TIMEOUT,
            )
            query_rows = client.query(
                collection_name=name,
                filter="",
                output_fields=FIELDS,
                limit=limit,
                offset=offset,
                function_chains=chain,
                consistency_level="Strong",
                timeout=TIMEOUT,
            )
            grep_by_id = assert_results(grep_rows, rows, expected, FIELDS, limit=limit, offset=offset)
            query_by_id = assert_results(query_rows, rows, expected, FIELDS, limit=limit, offset=offset)
            assert grep_by_id == query_by_id
        confirm_state(client, name, rows, sealed_ids)

    @pytest.mark.tags(CaseLabel.L1)
    def test_grep_without_vector_field(self, grep_client, request):
        """TC-L1-27. Load a collection without vectors or indexes and check filtered Grep spans on TEXT."""
        client = grep_client
        name = f"grep_l1_27_{uuid4().hex[:12]}"

        def drop_test_collection():
            client.drop_collection(collection_name=name, timeout=TIMEOUT)

        request.addfinalizer(drop_test_collection)
        schema = client.create_schema(auto_id=False, enable_dynamic_field=False)
        schema.add_field("id", DataType.INT64, is_primary=True)
        schema.add_field("repo", DataType.VARCHAR, max_length=64)
        schema.add_field("content", DataType.TEXT)
        client.create_collection(
            collection_name=name, schema=schema, shards_num=1, consistency_level="Strong", timeout=TIMEOUT
        )
        desc = client.describe_collection(collection_name=name, timeout=TIMEOUT)
        fields = {field["name"]: field["type"] for field in desc["fields"]}
        assert fields == {"id": DataType.INT64, "repo": DataType.VARCHAR, "content": DataType.TEXT}
        assert [field["name"] for field in desc["fields"] if field.get("is_primary")] == ["id"]

        rows = [
            {"id": 10, "repo": "other", "content": "error"},
            {"id": 20, "repo": "demo", "content": "头🙂\nerror error\nend"},
            {"id": 30, "repo": "demo", "content": "info only"},
        ]
        inserted = client.insert(collection_name=name, data=rows, timeout=TIMEOUT)
        assert inserted["insert_count"] == len(rows)
        client.flush(collection_name=name, timeout=TIMEOUT)
        assert client.list_indexes(collection_name=name, timeout=TIMEOUT) == []
        client.load_collection(collection_name=name, timeout=TIMEOUT)
        state = client.get_load_state(collection_name=name, timeout=TIMEOUT)
        assert state["state"] == LoadState.Loaded, state

        # Prove both repositories match before checking that the filter removes only ID 10.
        other = [detail("error", 1, 0, [(0, 5)])]
        demo = [detail("error error\n", 2, 8, [(0, 5), (6, 11)])]
        for args, expr, expected in [
            ("-F -e error", "", {10: other, 20: demo}),
            ("-F -e error", 'repo == "demo"', {20: demo}),
            ("-F -e absent", 'repo == "demo"', {}),
        ]:
            result = client.grep(
                collection_name=name,
                text_field="content",
                args=args,
                filter=expr,
                output_fields=["id", "repo", "content"],
                match_field="matches",
                limit=10,
                offset=0,
                consistency_level="Strong",
                timeout=TIMEOUT,
            )
            log.info(f"Grep without vector collection={name} args={args!r} filter={expr!r} rows={result!r}")
            assert_results(result, rows, expected, ["id", "repo", "content"])

    @pytest.mark.xdist_group("grep_validation_data")
    @pytest.mark.tags(CaseLabel.L1)
    def test_grep_utf8_argument_byte_limit(self, grep_client, grep_validation_data, request):
        """TC-L1-05. Both Grep entries accept the UTF-8 byte limit, reject one byte more, and recover."""
        client = grep_client
        name, rows = grep_validation_data["name"], grep_validation_data["rows"]
        budget = self._grep_argument_budget(request)
        literal_args = "-F -e 错误"
        literal_bytes = len(literal_args.encode("utf-8"))
        if budget < literal_bytes:
            pytest.skip(f"Grep limit {budget} bytes cannot fit the {literal_bytes}-byte literal request")

        # Unquoted spaces count toward the byte limit without changing the literal.
        at_limit = literal_args + " " * (budget - literal_bytes)
        over_limit = at_limit + " "
        assert len(at_limit.encode("utf-8")) == budget
        assert len(over_limit.encode("utf-8")) == budget + 1
        assert len(over_limit) < budget  # A character-count check would wrongly accept this request.
        reason = f"grep arguments too large: actual={budget + 1} bytes, limit={budget} bytes"
        expected = {6: [detail("中文 error 错误", 1, 0, [(13, 19)])]}

        matched = client.grep(
            collection_name=name,
            text_field="content",
            args=at_limit,
            filter="",
            output_fields=FIELDS,
            limit=100,
            match_field="matches",
            consistency_level="Strong",
            timeout=TIMEOUT,
        )
        assert_results(matched, rows, expected, FIELDS)
        with pytest.raises(MilvusException) as caught:
            client.grep(
                collection_name=name,
                text_field="content",
                args=over_limit,
                filter="",
                output_fields=FIELDS,
                limit=100,
                match_field="matches",
                consistency_level="Strong",
                timeout=TIMEOUT,
            )
        error = caught.value
        assert not isinstance(error, ParamError), error
        assert error.code == 1102 and reason in error.message, error
        recovered = client.grep(
            collection_name=name,
            text_field="content",
            args=literal_args,
            filter="",
            output_fields=FIELDS,
            limit=100,
            match_field="matches",
            consistency_level="Strong",
            timeout=TIMEOUT,
        )
        assert_results(recovered, rows, expected, FIELDS)

        chain = FunctionChain(FunctionChainStage.QUERY_SCAN, name="grep", output_columns=["matches"])
        chain.grep("content", arguments=at_limit, output="matches")
        matched = client.query(
            collection_name=name,
            filter="",
            output_fields=FIELDS,
            limit=100,
            function_chains=chain,
            consistency_level="Strong",
            timeout=TIMEOUT,
        )
        assert_results(matched, rows, expected, FIELDS)
        chain = FunctionChain(FunctionChainStage.QUERY_SCAN, name="grep", output_columns=["matches"])
        chain.grep("content", arguments=over_limit, output="matches")
        with pytest.raises(MilvusException) as caught:
            client.query(
                collection_name=name,
                filter="",
                output_fields=FIELDS,
                limit=100,
                function_chains=chain,
                consistency_level="Strong",
                timeout=TIMEOUT,
            )
        error = caught.value
        assert not isinstance(error, ParamError), error
        assert error.code == 1102 and reason in error.message, error
        chain = FunctionChain(FunctionChainStage.QUERY_SCAN, name="grep", output_columns=["matches"])
        chain.grep("content", arguments=literal_args, output="matches")
        recovered = client.query(
            collection_name=name,
            filter="",
            output_fields=FIELDS,
            limit=100,
            function_chains=chain,
            consistency_level="Strong",
            timeout=TIMEOUT,
        )
        assert_results(recovered, rows, expected, FIELDS)


class TestMilvusClientGrepProjectionSealedAndGrowing(GrepBase):
    """When to add tests here: projection and computed output alignment.

    Fixture: grep_projection_data, read-only complex data in both states.
    """

    @pytest.mark.tags(CaseLabel.L1)
    def test_output_fields_and_match_details(self, grep_client, grep_projection_data):
        """TC-L1-08.
        target: Projected fields and details belong to the same visible source row.
        method: Change Grep projections and check explicit chain detail export separately.
        expected: Full source content remains distinct from matching-line content.
        """
        client, data = grep_client, grep_projection_data
        name, rows, sealed_ids = data["name"], data["rows"], data["sealed_ids"]
        confirm_state(client, name, rows, sealed_ids)
        expected = {
            101: [detail("error\n", 2, 7, [(0, 5)])],
            202: [detail("中文 error", 1, 0, [(7, 12)])],
        }
        source_fields = ["id", "content", "repo", "path", "revision"]
        projections = [
            ["id"],
            ["id", "path", "revision", "score", "meta", "tags", "vector"],
            source_fields + ["score", "meta", "tags", "vector"],
        ]
        for fields in projections:
            for match_field in ("matches", "text_hits"):
                log.info(f"Grep projection fields={fields!r} match_field={match_field!r}")
                result = client.grep(
                    collection_name=name,
                    text_field="content",
                    args="-F -e error",
                    filter="",
                    output_fields=fields,
                    limit=100,
                    offset=0,
                    match_field=match_field,
                    consistency_level="Strong",
                    timeout=60,
                )
                assert_results(result, rows, expected, fields, match_field=match_field)
        for output_columns, match_field in [(["matches"], "matches"), ([], None)]:
            log.info(f"Query chain projection output_columns={output_columns!r}")
            chain = FunctionChain(FunctionChainStage.QUERY_SCAN, name="grep", output_columns=output_columns)
            chain.grep("content", arguments="-F -e error", output="matches")
            result = client.query(
                collection_name=name,
                filter="",
                output_fields=source_fields,
                limit=100,
                offset=0,
                function_chains=chain,
                consistency_level="Strong",
                timeout=60,
            )
            assert_results(result, rows, expected, source_fields, match_field=match_field)
        confirm_state(client, name, rows, sealed_ids)


class TestMilvusClientGrepFailureRecovery(GrepBase):
    @pytest.mark.tags(CaseLabel.L3)
    def test_combined_output_quota_and_recovery(self, grep_client, request):
        """An isolated 64 KiB quota permits the projected fields and Grep details separately and rejects their sum."""
        quota_key = "quotaAndLimits.limits.maxOutputSize"
        quota = 64 * 1024
        try:
            configured = self._config_value(request, quota_key)
        except KeyError as missing:
            # Both configuration endpoints can report the quota as absent when it uses the default.
            if missing.args != (quota_key.lower(),):
                raise
            pytest.skip(f"Dedicated profile {quota_key}={quota} is not configured")
        if int(configured) != quota:
            pytest.skip(f"Requires {quota_key}={quota} on the isolated cluster, got {configured}")

        client = grep_client
        rows = []
        for pk in (201, 202):
            hit_line = f"err-{pk} ".ljust(10 * 1024, "x")
            text = (hit_line + "\n").ljust(28 * 1024, "z")
            rows.append(source_row(pk, text))
        name = prepare_collection(client, request, rows, dtype=DataType.TEXT, state="sealed")["name"]
        hits = expected_literal(rows, "err")

        # Establish both controls with the exact projection and Grep arguments used below.
        projected = client.query(
            collection_name=name,
            filter="",
            output_fields=["id", "content"],
            limit=8,
            consistency_level="Strong",
            timeout=TIMEOUT,
        )
        assert_results(projected, rows, hits, ["id", "content"], match_field=None)
        details = client.grep(
            collection_name=name,
            text_field="content",
            args="-F -e err",
            match_field="matches",
            output_fields=["id"],
            limit=8,
            consistency_level="Strong",
            timeout=TIMEOUT,
        )
        assert_results(details, rows, hits, ["id"])

        first = client.grep(
            collection_name=name,
            text_field="content",
            args="-F -e err",
            match_field="matches",
            output_fields=["id", "content"],
            limit=1,
            consistency_level="Strong",
            timeout=TIMEOUT,
        )
        assert_results(first, rows, hits, ["id", "content"], limit=1)
        # A one-row prefix fits. Returning even that valid prefix here must fail the test.
        with pytest.raises(MilvusException) as caught:
            client.grep(
                collection_name=name,
                text_field="content",
                args="-F -e err",
                match_field="matches",
                output_fields=["id", "content"],
                limit=8,
                consistency_level="Strong",
                timeout=TIMEOUT,
            )
        error = caught.value
        if error.code == 2042:
            budget = re.search(
                r"estimated query output size (\d+) exceeds remaining output byte budget (\d+)", error.message
            )
            assert budget, error
            projected_size, remaining = map(int, budget.groups())
            assert 0 < remaining < projected_size <= quota, error
        else:
            assert error.code == 1100, error
            assert f"query results exceed the maxOutputSize Limit {quota}" in error.message, error
            assert "computed query results exceed" not in error.message, error

        recovered = client.grep(
            collection_name=name,
            text_field="content",
            args="-F -e err",
            match_field="matches",
            output_fields=["id"],
            limit=8,
            consistency_level="Strong",
            timeout=TIMEOUT,
        )
        assert_results(recovered, rows, hits, ["id"])

    @pytest.mark.tags(CaseLabel.L2)
    def test_read_deadline_and_recovery(self, grep_client, request):
        """A real Grep with a short RPC deadline must raise; the same query with a normal deadline must recover."""
        client = grep_client
        prefix = "x" * (2 * 1024 * 1024) + "\n"
        rows = [source_row(301, prefix + "err A"), source_row(302, prefix + "quiet"), source_row(303, prefix + "err B")]
        name = prepare_collection(client, request, rows, dtype=DataType.TEXT, state="sealed")["name"]
        hits = {
            301: [detail("err A", 2, len(prefix), [(0, 3)])],
            303: [detail("err B", 2, len(prefix), [(0, 3)])],
        }
        started = time.monotonic()
        baseline = client.grep(
            collection_name=name,
            text_field="content",
            args="-F -e err",
            match_field="matches",
            output_fields=["id"],
            limit=8,
            consistency_level="Strong",
            timeout=TIMEOUT,
        )
        elapsed = time.monotonic() - started
        assert_results(baseline, rows, hits, ["id"])

        # Bound the RPC to at most 1 ms and at most 1/20 of the real baseline for this exact scan.
        deadline = min(0.001, elapsed / 20)
        log.info(f"Grep deadline collection={name} baseline_seconds={elapsed:.6f} timeout_seconds={deadline:.6f}")
        with pytest.raises((grpc.RpcError, MilvusException)) as caught:
            client.grep(
                collection_name=name,
                text_field="content",
                args="-F -e err",
                match_field="matches",
                output_fields=["id"],
                limit=8,
                consistency_level="Strong",
                timeout=deadline,
            )
        error = caught.value
        if isinstance(error, grpc.RpcError):
            assert error.code() == grpc.StatusCode.DEADLINE_EXCEEDED, error
        else:
            assert error.code == 10001 and "deadline" in error.message.lower(), error

        recovered = client.grep(
            collection_name=name,
            text_field="content",
            args="-F -e err",
            match_field="matches",
            output_fields=["id"],
            limit=8,
            consistency_level="Strong",
            timeout=TIMEOUT,
        )
        assert_results(recovered, rows, hits, ["id"])


class TestMilvusClientGrepLifecycleIndependent(GrepBase):
    """When to add tests here: empty data, mutations or lifecycle-specific fixtures.

    Fixture: grep_client and per-test collections registered with request finalizers.
    """

    @pytest.mark.tags(CaseLabel.L1)
    @pytest.mark.asyncio
    @pytest.mark.parametrize("scenario", ["empty", "null", "filtered", "no_match"])
    async def test_empty_results(self, grep_client, request, scenario):
        """TC-L1-09, empty-result branches.
        target: Legal empty results remain decoded lists through the public SDK.
        method: Check all scenarios with grep; async/query only empty/no-match owners.
        expected: No missing response, parsing exception or accidental source rows.
        """
        texts = {"null": None, "filtered": "error", "no_match": "plain text"}
        rows = [] if scenario == "empty" else [source_row(1, texts[scenario])]
        name = prepare_collection(grep_client, request, rows)["name"]
        expr = "id < 0" if scenario == "filtered" else ""
        ordinary = grep_client.query(
            collection_name=name,
            filter="",
            output_fields=FIELDS,
            limit=100,
            offset=0,
            consistency_level="Strong",
            timeout=60,
        )
        assert_results(ordinary, rows, {row["id"]: [] for row in rows}, FIELDS, match_field=None)
        if scenario == "filtered":
            result = grep_client.grep(
                collection_name=name,
                text_field="content",
                args="-F -e error",
                filter="",
                output_fields=FIELDS,
                limit=100,
                offset=0,
                match_field="matches",
                consistency_level="Strong",
                timeout=60,
            )
            assert_results(result, rows, {1: [detail("error", 1, 0, [(0, 5)])]}, FIELDS)
        for match_field in ("matches", "text_hits"):
            result = grep_client.grep(
                collection_name=name,
                text_field="content",
                args="-F -e error",
                filter=expr,
                output_fields=FIELDS,
                limit=100,
                offset=0,
                match_field=match_field,
                consistency_level="Strong",
                timeout=60,
            )
            assert isinstance(result, list)
            assert len(result) == 0
        if scenario in ("empty", "no_match"):
            chain = FunctionChain(FunctionChainStage.QUERY_SCAN, name="grep", output_columns=["matches"])
            chain.grep("content", arguments="-F -e error", output="matches")
            result = grep_client.query(
                collection_name=name,
                filter=expr,
                output_fields=FIELDS,
                limit=100,
                offset=0,
                function_chains=chain,
                consistency_level="Strong",
                timeout=60,
            )
            assert isinstance(result, list)
            assert len(result) == 0
            self.init_async_milvus_client()
            async_client = self.async_milvus_client_wrap.async_milvus_client
            try:
                for match_field in ("matches", "text_hits"):
                    result = await async_client.grep(
                        collection_name=name,
                        text_field="content",
                        args="-F -e error",
                        filter=expr,
                        output_fields=FIELDS,
                        limit=100,
                        offset=0,
                        match_field=match_field,
                        consistency_level="Strong",
                        timeout=60,
                    )
                    assert isinstance(result, list)
                    assert len(result) == 0
            finally:
                await async_client.close()

    @pytest.mark.tags(CaseLabel.L1)
    @pytest.mark.parametrize("distribution", ["empty_shard", "nonmatching_shard", "all_nonmatching"])
    def test_empty_shard_results(self, grep_client, request, distribution):
        """TC-L1-09, actual shard distribution.
        target: Empty or nonmatching shards do not discard other shards' matches.
        method: Confirm populated insert channels from persistent segments after Flush.
        expected: One matching record survives; all-nonmatching data returns an empty list.
        """
        first_text = "plain text" if distribution == "all_nonmatching" else "error"
        rows = [source_row(1, first_text)]
        if distribution != "empty_shard":
            rows += [source_row(pk, "plain text") for pk in range(2, 1026)]
        name = prepare_collection(grep_client, request, rows, state="sealed", shards=2)["name"]
        assert grep_client.describe_collection(name, timeout=60)["num_shards"] == 2
        segments = grep_client.list_persistent_segments(name, timeout=60)
        channels = {s.insert_channel for s in segments if s.num_rows > 0}
        required = 1 if distribution == "empty_shard" else 2
        if len(channels) != required:
            pytest.skip(f"BLOCKED: need {required} populated shards, observed {len(channels)}")
        # With one matching entity and two populated channels, at least one
        # populated shard has no match. A one-entity collection leaves one empty.
        log.info(
            f"Grep shard evidence collection={name} channels={sorted(channels)} "
            f"segments={[(s.segment_id, s.insert_channel, s.num_rows) for s in segments]}"
        )
        expected = {} if distribution == "all_nonmatching" else {1: [detail("error", 1, 0, [(0, 5)])]}
        result = grep_client.grep(
            collection_name=name,
            text_field="content",
            args="-F -e error",
            filter="",
            output_fields=FIELDS,
            limit=100,
            offset=0,
            match_field="matches",
            consistency_level="Strong",
            timeout=60,
        )
        assert_results(result, rows, expected, FIELDS)

    @pytest.mark.tags(CaseLabel.L1)
    def test_upsert_delete_and_visible_version(self, grep_client, request):
        """TC-L1-11.
        target: Current source fields and match details replace old sealed versions.
        method: V1 -> V2 -> V3 -> delete, with an unchanged matching control record.
        expected: No old hit revival; V3 points to line two at byte offset seven.
        """
        client = grep_client
        name = f"grep_l1_11_{uuid4().hex[:12]}"

        def drop_test_collection():
            if client.has_collection(name, timeout=60):
                client.drop_collection(name, timeout=60)

        request.addfinalizer(drop_test_collection)
        schema = client.create_schema(auto_id=False, enable_dynamic_field=False)
        schema.add_field("id", DataType.INT64, is_primary=True)
        schema.add_field("vector", DataType.FLOAT_VECTOR, dim=4)
        schema.add_field("content", DataType.VARCHAR, max_length=65535, nullable=True)
        for field in ("repo", "path", "revision"):
            schema.add_field(field, DataType.VARCHAR, max_length=256)
        client.create_collection(name, schema=schema, shards_num=1, consistency_level="Strong", timeout=60)
        indexes = client.prepare_index_params()
        indexes.add_index("vector", index_type="FLAT", metric_type="L2")
        client.create_index(name, index_params=indexes, timeout=60)
        client.load_collection(name, replica_number=1, timeout=60)

        control = source_row(202, "error control")
        v1 = source_row(101, "error old", path="src/v1.py", revision="V1")
        v2 = source_row(101, "info only", path="src/v2.py", revision="V2")
        v3 = source_row(101, "header\n  error new", path="src/v3.py", revision="V3")
        control_hit = {202: [detail("error control", 1, 0, [(0, 5)])]}
        v1_hits = {101: [detail("error old", 1, 0, [(0, 5)])], **control_hit}
        stages = [
            ("V1", [v1, control], v1_hits),
            ("V1 sealed", [v1, control], v1_hits),
            ("V2", [v2, control], control_hit),
            ("V3", [v3, control], {101: [detail("  error new", 2, 7, [(2, 7)])], **control_hit}),
            ("deleted", [control], control_hit),
        ]

        v1_sealed_ids = set()

        def sealed_layout():
            loaded = {
                seg.segment_id: seg.num_rows
                for seg in client.list_loaded_segments(collection_name=name, timeout=60)
                if seg.state == SegmentState.Sealed and seg.num_rows > 0
            }
            parents = {
                seg.segment_id: tuple(seg.compaction_from or ())
                for seg in client.list_persistent_segments(collection_name=name, timeout=60)
            }
            # A sort-compaction replacement of V1 is still V1, even if IDs change between samples.
            while True:
                successors = {sid for sid, sources in parents.items() if sources and set(sources) <= v1_sealed_ids}
                if successors <= v1_sealed_ids:
                    break
                v1_sealed_ids.update(successors)
            return loaded, parents

        missing_mixed_states = []
        for stage, visible_rows, expected_hits in stages:
            if stage == "V1":
                inserted = client.insert(collection_name=name, data=[v1, control], timeout=60)
                assert inserted["insert_count"] == 2
            elif stage == "V1 sealed":
                client.flush(collection_name=name, timeout=60)
                confirm_state(client, name, [v1, control], {101, 202}, wait=True)
                original, _ = sealed_layout()
                assert sum(original.values()) == 2, original
                v1_sealed_ids.update(original)
            elif stage in ("V2", "V3"):
                replacement = v2 if stage == "V2" else v3
                updated = client.upsert(collection_name=name, data=[replacement], partial_update=False, timeout=60)
                assert updated["upsert_count"] == 1
            elif stage == "deleted":
                deleted = client.delete(collection_name=name, ids=[101], timeout=60)
                assert deleted["delete_count"] == 1

            ordinary = client.query(
                collection_name=name,
                filter="",
                output_fields=FIELDS,
                limit=100,
                consistency_level="Strong",
                timeout=60,
            )
            assert_results(ordinary, visible_rows, {row["id"]: [] for row in visible_rows}, FIELDS, match_field=None)
            hits = client.grep(
                collection_name=name,
                text_field="content",
                args="-F -e error",
                filter="",
                output_fields=FIELDS,
                limit=100,
                offset=0,
                match_field="matches",
                consistency_level="Strong",
                timeout=60,
            )
            assert_results(hits, visible_rows, expected_hits, FIELDS)

            if stage in ("V2", "V3"):
                deadline = time.monotonic() + 60
                while True:
                    before = sealed_layout()
                    sealed_rows = client.query(
                        collection_name=name,
                        filter="",
                        output_fields=FIELDS,
                        limit=100,
                        ignore_growing=True,
                        consistency_level="Strong",
                        timeout=60,
                    )
                    after = sealed_layout()
                    loaded, persistent = after
                    log.info(
                        f"Grep version evidence collection={name} stage={stage} before={before} after={after} "
                        f"v1_sealed_segments={sorted(v1_sealed_ids)} sealed_rows={sealed_rows!r}"
                    )
                    # A changed segment ID can still represent the same two V1 rows after a sort.
                    if all(
                        sum(sizes.values()) == 2 and sizes.keys() <= v1_sealed_ids and sizes.keys() <= parents.keys()
                        for sizes, parents in (before, after)
                    ):
                        assert_results(sealed_rows, [control], {202: []}, FIELDS, match_field=None)
                        break

                    # Skip only with independent evidence of additional sealed data.
                    if (
                        before == after
                        and loaded.keys() <= persistent.keys()
                        and loaded.keys() - v1_sealed_ids
                        and sum(loaded.values()) > 2
                    ):
                        missing_mixed_states.append(stage)
                        break
                    assert time.monotonic() < deadline, (stage, before, after, v1_sealed_ids)
                    time.sleep(0.5)

        if missing_mixed_states:
            pytest.skip(
                f"BLOCKED: functional assertions passed; old Sealed/new Growing state unavailable at {missing_mixed_states}"
            )

    @pytest.mark.tags(CaseLabel.L1)
    def test_long_text_positions_and_reload(self, grep_client, request):
        """TC-L1-21.
        target: Long TEXT retains complete source and hits beyond 64 KiB.
        method: Search literal markers before Flush, after sealed load, and after reload.
        expected: Exact full-text lengths/hashes and every first/middle/last byte span.
        """
        client = grep_client
        name = f"grep_l1_21_{uuid4().hex[:12]}"
        single = "GREP_HEAD " + "🙂中" * 10000 + " GREP_MIDDLE " + "x" * 70000 + " GREP_TAIL"
        multi = "GREP_HEAD\n" + ("中文🙂 ordinary line\n" * 40000) + "GREP_MIDDLE\n" + "x\n" * 10000 + "GREP_TAIL"
        rows = [
            source_row(1, single),
            source_row(2, multi),
            source_row(3, multi),
            source_row(4, None),
            source_row(5, ""),
        ]
        content_bytes = {row["id"]: row["content"].encode("utf-8") for row in rows if row["content"] is not None}
        fingerprints = {pk: (len(raw), hashlib.sha256(raw).hexdigest()) for pk, raw in content_bytes.items()}
        expected = {pattern: expected_literal(rows, pattern) for pattern in ("GREP_HEAD", "GREP_MIDDLE", "GREP_TAIL")}
        all_ids = {row["id"] for row in rows}

        schema = client.create_schema(auto_id=False, enable_dynamic_field=False)
        schema.add_field("id", DataType.INT64, is_primary=True)
        schema.add_field("vector", DataType.FLOAT_VECTOR, dim=4)
        schema.add_field("content", DataType.TEXT, nullable=True)
        for field in ("repo", "path", "revision"):
            schema.add_field(field, DataType.VARCHAR, max_length=256)
        register_collection_cleanup(request, client, name)
        client.create_collection(
            collection_name=name, schema=schema, shards_num=1, consistency_level="Strong", timeout=60
        )
        vector_indexes = client.prepare_index_params()
        vector_indexes.add_index(field_name="vector", index_type="FLAT", metric_type="L2")
        client.create_index(collection_name=name, index_params=vector_indexes, timeout=60)
        assert client.list_indexes(collection_name=name, field_name="content", timeout=60) == []
        client.load_collection(collection_name=name, replica_number=1, timeout=120)
        inserted = client.insert(collection_name=name, data=rows, timeout=60)
        assert inserted["insert_count"] == len(rows)
        log.info(f"Long TEXT source collection={name} fingerprints={fingerprints}")

        for stage in ("growing", "sealed", "reloaded"):
            if stage == "sealed":
                client.flush(collection_name=name, timeout=120)
            elif stage == "reloaded":
                client.release_collection(collection_name=name, timeout=60)
                deadline = time.monotonic() + 60
                while True:
                    load_state = client.get_load_state(collection_name=name, timeout=10)
                    if load_state["state"] == LoadState.NotLoad:
                        break
                    assert time.monotonic() < deadline, load_state
                    time.sleep(1)
                log.info(f"Long TEXT released collection={name} state={load_state}")
                client.load_collection(collection_name=name, replica_number=1, timeout=120)

            load_state = client.get_load_state(collection_name=name, timeout=60)
            assert load_state["state"] == LoadState.Loaded, load_state
            ordinary = client.query(
                collection_name=name,
                filter="",
                output_fields=FIELDS,
                limit=100,
                consistency_level="Strong",
                ignore_growing=False,
                timeout=60,
            )
            visible = assert_results(ordinary, rows, {pk: [] for pk in all_ids}, FIELDS, match_field=None)

            expected_sealed = set() if stage == "growing" else all_ids
            confirm_state(client, name, rows, expected_sealed, wait=True)
            log.info(
                f"Long TEXT visible collection={name} stage={stage} load={load_state} "
                f"ids={sorted(visible)} confirmed_sealed_ids={sorted(expected_sealed)}"
            )

            for pattern, expected_hits in expected.items():
                actual = client.grep(
                    collection_name=name,
                    text_field="content",
                    args=f"-F -e {pattern}",
                    filter="",
                    output_fields=FIELDS,
                    limit=100,
                    offset=0,
                    match_field="matches",
                    consistency_level="Strong",
                    timeout=60,
                )
                found = assert_results(actual, rows, expected_hits, FIELDS)
                evidence = {}
                for pk, result in found.items():
                    returned = result["content"].encode("utf-8")
                    fingerprint = (len(returned), hashlib.sha256(returned).hexdigest())
                    assert fingerprint == fingerprints[pk], (stage, pattern, pk, fingerprint)
                    assert returned == content_bytes[pk], (stage, pattern, pk)
                    evidence[pk] = {
                        "path": result["path"],
                        "content_bytes": fingerprint[0],
                        "sha256": fingerprint[1],
                        "matches": [
                            {key: hit[key] for key in ("line_number", "absolute_offset", "starts", "ends")}
                            for hit in result["matches"]["items"]
                        ],
                    }
                log.info(f"Long TEXT Grep collection={name} stage={stage} pattern={pattern} hits={evidence}")

    @pytest.mark.tags(CaseLabel.L1)
    def test_manual_partition_filters(self, grep_client, request):
        """TC-L1-12, manual partitions.
        target: Partition scope, scalar predicates and Grep jointly select records.
        method: Run both public entries with all partitions loaded, only p_a loaded, and after reload.
        expected: Exact results and distinct server errors for missing and unloaded partitions.
        """
        client = grep_client
        name = f"grep_l1_12_manual_{uuid4().hex[:12]}"

        def drop_test_collection():
            if client.has_collection(name, timeout=60):
                client.drop_collection(name, timeout=60)

        request.addfinalizer(drop_test_collection)
        schema = client.create_schema(auto_id=False, enable_dynamic_field=False)
        schema.add_field("id", DataType.INT64, is_primary=True)
        schema.add_field("vector", DataType.FLOAT_VECTOR, dim=4)
        schema.add_field("content", DataType.VARCHAR, max_length=65535)
        for field in ("repo", "path", "revision"):
            schema.add_field(field, DataType.VARCHAR, max_length=256)
        client.create_collection(name, schema=schema, shards_num=1, consistency_level="Strong", timeout=60)

        partitions = {
            "_default": [source_row(100, "error", path="src/default.py")],
            "p_a": [
                source_row(101, "error", path="src/a.py"),
                source_row(102, "error", repo="other", path="src/a.py"),
                source_row(103, "error", path="docs/a.md"),
            ],
            "p_b": [source_row(201, "error", path="src/b.py"), source_row(202, "info", path="src/b.py")],
            "p_empty": [],
        }
        for partition, records in partitions.items():
            if partition != "_default":
                client.create_partition(collection_name=name, partition_name=partition, timeout=60)
            if records:
                inserted = client.insert(collection_name=name, data=records, partition_name=partition, timeout=60)
                assert inserted["insert_count"] == len(records)

        indexes = client.prepare_index_params()
        indexes.add_index("vector", index_type="FLAT", metric_type="L2")
        client.create_index(name, index_params=indexes, timeout=60)
        assert set(client.list_partitions(collection_name=name, timeout=60)) == set(partitions)
        all_rows = [row for records in partitions.values() for row in records]
        fixed_filter = 'repo == "demo" and path like "src/%"'
        # Each row lists the expected IDs from ordinary Query and then Grep.
        scope_matrix = [
            (["p_a"], {101}, {101}),
            (["p_b"], {201, 202}, {201}),
            (["p_a", "p_b"], {101, 201, 202}, {101, 201}),
            (["p_empty"], set(), set()),
            (["p_a", "p_empty"], {101}, {101}),
            (None, {100, 101, 201, 202}, {100, 101, 201}),
        ]
        chain = FunctionChain(FunctionChainStage.QUERY_SCAN, name="grep", output_columns=["matches"])
        chain.grep("content", arguments="-F -e error", output="matches")

        for phase in ("all", "only_p_a", "reloaded"):
            if phase == "only_p_a":
                client.release_collection(collection_name=name, timeout=60)
                client.load_partitions(collection_name=name, partition_names=["p_a"], timeout=60)
                assert client.get_load_state(name, partition_name="p_a", timeout=60)["state"] == LoadState.Loaded
                assert client.get_load_state(name, partition_name="p_b", timeout=60)["state"] == LoadState.NotLoad
                cases = [
                    (["p_b"], fixed_filter, {}, None, 201),
                    (["p_a", "p_b"], fixed_filter, {}, None, 201),
                    (["p_a"], fixed_filter, {}, {101}, None),
                ]
            else:
                client.load_partitions(collection_name=name, partition_names=list(partitions), timeout=60)
                assert client.get_load_state(name, partition_name="p_empty", timeout=60)["state"] == LoadState.Loaded
                cases = [(scope, fixed_filter, {}, grep_ids, None) for scope, _, grep_ids in scope_matrix]

            if phase == "all":
                baseline = client.query(
                    collection_name=name,
                    filter="",
                    output_fields=FIELDS,
                    limit=100,
                    consistency_level="Strong",
                    timeout=60,
                )
                assert_results(baseline, all_rows, {row["id"]: [] for row in all_rows}, FIELDS, match_field=None)
                for scope, query_ids, _ in scope_matrix:
                    ordinary = client.query(
                        collection_name=name,
                        filter=fixed_filter,
                        partition_names=scope,
                        output_fields=FIELDS,
                        limit=100,
                        consistency_level="Strong",
                        timeout=60,
                    )
                    assert_results(ordinary, all_rows, {pk: [] for pk in query_ids}, FIELDS, match_field=None)
                cases += [
                    (["p_a", "p_b"], 'repo == "other" or path like "src/b%"', {}, {102, 201}, None),
                    (["p_a", "p_b"], 'not (repo == "other") and path like "src/%"', {}, {101, 201}, None),
                    (["p_a", "p_b"], 'repo in ["demo", "unused"] and id >= 102 and id < 201', {}, {103}, None),
                    (
                        ["p_a", "p_b"],
                        'repo == {repo} and path like "src/%" and id >= {lower}',
                        {"repo": "demo", "lower": 200},
                        {201},
                        None,
                    ),
                    (["p_missing"], fixed_filter, {}, None, 1100),
                    (["p_a", "p_missing"], fixed_filter, {}, None, 1100),
                    (["p_a"], fixed_filter, {}, {101}, None),
                ]

            for scope, expr, params, ids, error_code in cases:
                log.info(f"Grep partition case phase={phase} scope={scope} filter={expr!r} params={params}")
                with pytest.raises(MilvusException) if error_code else nullcontext() as grep_error:
                    grep_rows = client.grep(
                        collection_name=name,
                        text_field="content",
                        args="-F -e error",
                        filter=expr,
                        filter_params=params,
                        partition_names=scope,
                        output_fields=FIELDS,
                        limit=100,
                        offset=0,
                        match_field="matches",
                        consistency_level="Strong",
                        timeout=60,
                    )
                with pytest.raises(MilvusException) if error_code else nullcontext() as query_error:
                    chain_rows = client.query(
                        collection_name=name,
                        filter=expr,
                        filter_params=params,
                        partition_names=scope,
                        function_chains=chain,
                        output_fields=FIELDS,
                        limit=100,
                        offset=0,
                        consistency_level="Strong",
                        timeout=60,
                    )
                if error_code:
                    reason = "partition name p_missing not found" if error_code == 1100 else "partition not loaded"
                    for caught in (grep_error, query_error):
                        assert not isinstance(caught.value, ParamError), caught.value
                        assert caught.value.code == error_code, caught.value
                        assert reason in caught.value.message.lower(), caught.value
                    continue

                expected = expected_literal(all_rows, "error", lambda row: row["id"] in ids)
                assert set(expected) == ids
                assert assert_results(grep_rows, all_rows, expected, FIELDS) == assert_results(
                    chain_rows, all_rows, expected, FIELDS
                )

    @pytest.mark.tags(CaseLabel.L1)
    def test_partition_key_filters(self, grep_client, request):
        """TC-L1-12, Partition Key with tenant/repo/path scopes."""
        client = grep_client
        name = f"grep_l1_12_tenant_{uuid4().hex[:12]}"

        def drop_test_collection():
            if client.has_collection(name, timeout=60):
                client.drop_collection(name, timeout=60)

        request.addfinalizer(drop_test_collection)
        schema = client.create_schema(auto_id=False, enable_dynamic_field=False)
        schema.add_field("id", DataType.INT64, is_primary=True)
        schema.add_field("vector", DataType.FLOAT_VECTOR, dim=4)
        schema.add_field("content", DataType.VARCHAR, max_length=65535)
        for field in ("repo", "path", "revision"):
            schema.add_field(field, DataType.VARCHAR, max_length=256)
        schema.add_field("tenant", DataType.VARCHAR, max_length=32, is_partition_key=True)
        client.create_collection(
            name,
            schema=schema,
            shards_num=1,
            num_partitions=8,
            consistency_level="Strong",
            timeout=60,
        )
        rows = [
            dict(source_row(1, "error a", path="src/a.py"), tenant="A"),
            dict(source_row(2, "error b", path="src/b.py"), tenant="B"),
            dict(source_row(3, "plain", path="src/clean.py"), tenant="A"),
            dict(source_row(4, "error docs", path="docs/a.md"), tenant="A"),
            dict(source_row(5, "error other", repo="other", path="src/a.py"), tenant="A"),
        ]
        assert client.insert(collection_name=name, data=rows, timeout=60)["insert_count"] == len(rows)
        indexes = client.prepare_index_params()
        indexes.add_index("vector", index_type="FLAT", metric_type="L2")
        client.create_index(name, index_params=indexes, timeout=60)
        client.load_collection(collection_name=name, replica_number=1, timeout=60)
        fields = [*FIELDS, "tenant"]
        chain = FunctionChain(FunctionChainStage.QUERY_SCAN, name="grep", output_columns=["matches"])
        chain.grep("content", arguments="-F -e error", output="matches")
        for expr, query_ids, grep_ids in [
            ('tenant == "A"', {1, 3, 4, 5}, {1, 4, 5}),
            ('tenant in ["A", "B"]', {1, 2, 3, 4, 5}, {1, 2, 4, 5}),
            ('tenant == "missing"', set(), set()),
            ('tenant == "A" and repo == "demo" and path like "src/%"', {1, 3}, {1}),
        ]:
            ordinary = client.query(
                collection_name=name,
                filter=expr,
                output_fields=fields,
                limit=100,
                consistency_level="Strong",
                timeout=60,
            )
            assert_results(ordinary, rows, {pk: [] for pk in query_ids}, fields, match_field=None)
            grep_rows = client.grep(
                collection_name=name,
                text_field="content",
                args="-F -e error",
                filter=expr,
                output_fields=fields,
                limit=100,
                offset=0,
                match_field="matches",
                consistency_level="Strong",
                timeout=60,
            )
            chain_rows = client.query(
                collection_name=name,
                filter=expr,
                function_chains=chain,
                output_fields=fields,
                limit=100,
                offset=0,
                consistency_level="Strong",
                timeout=60,
            )
            expected = expected_literal(rows, "error", lambda row: row["id"] in grep_ids)
            assert set(expected) == grep_ids
            assert assert_results(grep_rows, rows, expected, fields) == assert_results(
                chain_rows, rows, expected, fields
            )

    @pytest.mark.tags(CaseLabel.L1)
    def test_database_isolation(self, grep_client, request):
        """TC-L1-12, switch databases with the same collection name and primary keys."""
        client = grep_client
        databases = [f"grep_l1_12_db_{uuid4().hex[:12]}" for _ in range(2)]
        name = f"grep_l1_12_same_{uuid4().hex[:12]}"

        def cleanup_databases():
            admin = new_client()
            try:
                existing = admin.list_databases(timeout=60)
                for db in databases:
                    if db in existing:
                        admin.use_database(db, timeout=60)
                        if admin.has_collection(name, timeout=60):
                            admin.drop_collection(name, timeout=60)
                        admin.use_database("default", timeout=60)
                        admin.drop_database(db, timeout=60)
            finally:
                admin.close()

        request.addfinalizer(cleanup_databases)
        schema = client.create_schema(auto_id=False, enable_dynamic_field=False)
        schema.add_field("id", DataType.INT64, is_primary=True)
        schema.add_field("vector", DataType.FLOAT_VECTOR, dim=4)
        schema.add_field("content", DataType.VARCHAR, max_length=65535)
        for field in ("repo", "path", "revision"):
            schema.add_field(field, DataType.VARCHAR, max_length=256)
        rows_by_database = [
            [
                source_row(1, "db_0\nerror 0", path="src/db0.py", revision="database_0"),
                source_row(2, "plain"),
            ],
            [
                source_row(1, "中文 error 1", path="src/db1.py", revision="database_1"),
                source_row(2, "error second"),
            ],
        ]
        for db, rows in zip(databases, rows_by_database, strict=True):
            client.create_database(db_name=db, timeout=60)
            client.use_database(db_name=db, timeout=60)
            client.create_collection(name, schema=schema, shards_num=1, consistency_level="Strong", timeout=60)
            assert client.insert(collection_name=name, data=rows, timeout=60)["insert_count"] == 2
            indexes = client.prepare_index_params()
            indexes.add_index("vector", index_type="FLAT", metric_type="L2")
            client.create_index(name, index_params=indexes, timeout=60)
            client.load_collection(collection_name=name, replica_number=1, timeout=60)

        chain = FunctionChain(FunctionChainStage.QUERY_SCAN, name="grep", output_columns=["matches"])
        chain.grep("content", arguments="-F -e error", output="matches")
        for idx, ids in [(0, {1}), (1, {1, 2}), (0, {1})]:
            client.use_database(db_name=databases[idx], timeout=60)
            rows = rows_by_database[idx]
            ordinary = client.query(
                collection_name=name,
                filter="",
                output_fields=FIELDS,
                limit=100,
                consistency_level="Strong",
                timeout=60,
            )
            assert_results(ordinary, rows, {1: [], 2: []}, FIELDS, match_field=None)
            grep_rows = client.grep(
                collection_name=name,
                text_field="content",
                args="-F -e error",
                filter="",
                output_fields=FIELDS,
                limit=100,
                offset=0,
                match_field="matches",
                consistency_level="Strong",
                timeout=60,
            )
            chain_rows = client.query(
                collection_name=name,
                filter="",
                function_chains=chain,
                output_fields=FIELDS,
                limit=100,
                offset=0,
                consistency_level="Strong",
                timeout=60,
            )
            expected = expected_literal(rows, "error")
            assert set(expected) == ids
            assert assert_results(grep_rows, rows, expected, FIELDS) == assert_results(
                chain_rows, rows, expected, FIELDS
            )


class GrepNgramBase(GrepBase):
    def _ngram_threshold(self, request):
        threshold = int(self._config_value(request, "indexCoord.segment.minSegmentNumRowsToEnableIndex"))
        assert threshold >= 0, threshold
        return threshold

    def _wait_for_content_ngram(
        self,
        client,
        indexed_name,
        row_count,
        threshold,
        *,
        raw_name=None,
        require_all_segments=True,
        warmup_args="-F -e grep_ngram_warmup_probe",
    ):
        """Check index progress and the content index actually loaded on each Sealed segment."""
        if raw_name is not None:
            assert client.list_indexes(collection_name=raw_name, field_name="content", timeout=60) == []
        assert client.list_indexes(collection_name=indexed_name, field_name="content", timeout=60) == ["content_ngram"]
        desc = client.describe_collection(collection_name=indexed_name, timeout=60)
        collection_id = int(desc["collection_id"])
        field_id = next(int(field["field_id"]) for field in desc["fields"] if field["name"] == "content")

        deadline = time.monotonic() + 120
        warmup_sent = False
        while True:
            info = client.describe_index(collection_name=indexed_name, index_name="content_ngram", timeout=60)
            assert info is not None and info["field_name"] == "content" and info["index_type"] == "NGRAM", info
            assert info["state"] != "Failed", info
            sealed_sizes = {
                segment.segment_id: segment.num_rows
                for segment in client.list_loaded_segments(collection_name=indexed_name, timeout=60)
                if segment.state == SegmentState.Sealed and segment.num_rows > 0
            }
            ready = (
                info["state"] == "Finished"
                and info["total_rows"] == info["indexed_rows"] == row_count
                and info["pending_index_rows"] == 0
                and sum(sealed_sizes.values()) == row_count
            )
            evidence = {}
            if ready:
                segments = self._read_management("_qn/segments", {"collection_id": collection_id})
                for segment in segments or []:
                    if int(segment["collection_id"]) != collection_id or segment["state"].lower() != "sealed":
                        continue
                    sid = int(segment["segment_id"])
                    if sid not in sealed_sizes:
                        continue
                    # An observed segment without a content index is different from a missing segment.
                    evidence[sid] = [
                        {
                            "build_id": int(field.get("build_id", 0)),
                            "index_size": int(field.get("index_size", 0)),
                            "is_loaded": field.get("is_loaded", "<missing>"),
                        }
                        for field in segment.get("index_fields", [])
                        if int(field["field_id"]) == field_id
                    ]
                if evidence.keys() == sealed_sizes.keys():
                    eligible = {sid for sid, size in sealed_sizes.items() if size >= threshold}
                    if require_all_segments and len(eligible) != len(sealed_sizes):
                        pytest.skip(f"{indexed_name}: Sealed segments below threshold={threshold}: {sealed_sizes}")
                    built, loaded = set(), set()
                    for sid, fields in evidence.items():
                        for field in fields:
                            if field["build_id"] <= 0 or field["index_size"] <= 0:
                                continue
                            built.add(sid)
                            # QueryNode may omit false or encode the flag as a string.
                            if str(field.get("is_loaded")).lower() == "true":
                                loaded.add(sid)
                    fallback_empty = all(
                        field["index_size"] == 0 for sid in sealed_sizes.keys() - eligible for field in evidence[sid]
                    )
                    if built == eligible and fallback_empty:
                        if loaded == eligible:
                            break
                        # A lazy index may need a read. Only the next segment snapshot can confirm readiness.
                        if not warmup_sent:
                            log.info(f"Grep NGRAM warm-up collection={indexed_name} content_indexes={evidence}")
                            client.grep(
                                collection_name=indexed_name,
                                text_field="content",
                                args=warmup_args,
                                filter="",
                                output_fields=["id"],
                                limit=1,
                                consistency_level="Strong",
                                timeout=TIMEOUT,
                            )
                            warmup_sent = True
            assert time.monotonic() < deadline, (
                f"NGRAM not ready collection={indexed_name} field_id={field_id} threshold={threshold} "
                f"sealed_sizes={sealed_sizes} content_indexes={evidence} warmup_sent={warmup_sent} index={info}"
            )
            time.sleep(1)
        log.info(
            f"Grep NGRAM collection={indexed_name} field_id={field_id} threshold={threshold} "
            f"sealed_sizes={sealed_sizes} content_indexes={evidence} warmup_sent={warmup_sent} index={info}"
        )
        return info


class TestMilvusClientGrepNgramSealedOnly(GrepNgramBase):
    """Sealed collections with and without an explicit text NGRAM index."""

    def _prepare_varchar_ngram_pair(self, client, request, rows, *, prefix, nullable):
        """Build independent scan and NGRAM collections from this test's VARCHAR corpus."""
        threshold = self._ngram_threshold(request)
        # Leave the original IDs, result pages, and per-repo byte counts intact.
        if threshold > len(rows):
            start = max(row["id"] for row in rows) + 1
            rows = rows + [
                source_row(start + i, "ordinary filler", repo="padding") for i in range(threshold - len(rows))
            ]
        row_count = len(rows)
        prefix = f"{prefix}_{uuid4().hex[:12]}"
        raw_name, indexed_name = f"{prefix}_raw", f"{prefix}_ngram"
        names = (raw_name, indexed_name)

        def drop_test_collections():
            try:
                client.drop_collection(collection_name=raw_name, timeout=60)
            finally:
                client.drop_collection(collection_name=indexed_name, timeout=60)

        request.addfinalizer(drop_test_collections)

        schema = client.create_schema(auto_id=False, enable_dynamic_field=False)
        schema.add_field("id", DataType.INT64, is_primary=True)
        schema.add_field("vector", DataType.FLOAT_VECTOR, dim=4)
        schema.add_field("content", DataType.VARCHAR, max_length=65535, nullable=nullable)
        for field in ("repo", "path", "revision"):
            schema.add_field(field, DataType.VARCHAR, max_length=256)
        vector_index = client.prepare_index_params()
        vector_index.add_index(field_name="vector", index_type="FLAT", metric_type="L2")
        for name in names:
            client.create_collection(
                collection_name=name, schema=schema, shards_num=1, consistency_level="Strong", timeout=60
            )
            for start in range(0, row_count, 2048):
                batch = rows[start : start + 2048]
                inserted = client.insert(collection_name=name, data=batch, timeout=60)
                assert inserted["insert_count"] == len(batch)
            client.flush(collection_name=name, timeout=60)
            client.create_index(collection_name=name, index_params=vector_index, timeout=180)

        ngram = client.prepare_index_params()
        ngram.add_index(
            field_name="content",
            index_type="NGRAM",
            index_name="content_ngram",
            params={"min_gram": 3, "max_gram": 3},
        )
        client.create_index(collection_name=indexed_name, index_params=ngram, sync=True, timeout=180)
        for name in names:
            client.load_collection(collection_name=name, replica_number=1, timeout=180)
            load_state = client.get_load_state(collection_name=name, timeout=60)
            assert load_state["state"] == LoadState.Loaded, load_state
            deadline = time.monotonic() + 60
            while True:
                sealed = {
                    segment.segment_id: segment
                    for segment in client.list_loaded_segments(collection_name=name, timeout=60)
                    if segment.state == SegmentState.Sealed
                }
                flushed = {
                    segment.segment_id
                    for segment in client.list_persistent_segments(
                        collection_name=name, states=[ClientSegmentState.Flushed], timeout=60
                    )
                }
                sealed_sizes = {sid: segment.num_rows for sid, segment in sealed.items()}
                if set(sealed) <= flushed and sum(sealed_sizes.values()) == row_count:
                    break
                assert time.monotonic() < deadline, (name, row_count, sealed_sizes, flushed)
                time.sleep(1)
            collection_id = next(iter(sealed.values())).collection_id
            log.info(f"Grep VARCHAR ready collection={name} collection_id={collection_id} sealed_sizes={sealed_sizes}")

        info = self._wait_for_content_ngram(client, indexed_name, row_count, threshold, raw_name=raw_name)
        assert info["min_gram"] == info["max_gram"] == "3", info
        return raw_name, indexed_name

    @pytest.mark.tags(CaseLabel.L1)
    @pytest.mark.parametrize("dtype", [DataType.VARCHAR, DataType.TEXT], ids=["VARCHAR", "TEXT"])
    @pytest.mark.parametrize("size_case", ["1023-rows", "indexed"])
    def test_grep_results_with_and_without_ngram(self, grep_client, request, dtype, size_case):
        """TC-L1-14. Verify per-segment NGRAM artifacts before comparing Grep results with a scan."""
        client = grep_client
        threshold = self._ngram_threshold(request)
        row_count = 1023 if size_case == "1023-rows" else max(2048, threshold)
        prefix = f"grep_l1_14_{dtype.name.lower()}_{uuid4().hex[:12]}"
        raw_name, indexed_name = f"{prefix}_raw", f"{prefix}_ngram"
        names = (raw_name, indexed_name)

        def drop_test_collections():
            try:
                client.drop_collection(collection_name=raw_name, timeout=60)
            finally:
                client.drop_collection(collection_name=indexed_name, timeout=60)

        request.addfinalizer(drop_test_collections)
        special_texts = {
            1001: "foo123bar",
            1002: "bar123foo",
            1003: "foo\nbar",
            1004: "中文\nfoo42bar\nfoo999bar",
            1005: "FOO123BAR",
            1006: "foobaz",
            1007: "xx foo7bar yy",
            1008: "literal.a.b",
            1009: "foofoo",
            1010: "quux99",
            1011: "literalXaYb",
            1012: "foobar",
            1013: "foo123BAR",
        }
        check_text_filters = dtype == DataType.TEXT and size_case == "indexed"
        if check_text_filters:
            special_texts.update({1014: "router\n中文🙂 error", 1015: "worker error", 1016: "router healthy"})
        rows = [source_row(pk, special_texts.get(pk, f"ordinary row {pk}")) for pk in range(1, row_count + 1)]
        sealed_ids = {row["id"] for row in rows}
        schema = client.create_schema(auto_id=False, enable_dynamic_field=False)
        schema.add_field("id", DataType.INT64, is_primary=True)
        schema.add_field("vector", DataType.FLOAT_VECTOR, dim=4)
        if dtype == DataType.VARCHAR:
            schema.add_field("content", DataType.VARCHAR, max_length=65535, nullable=True)
        elif check_text_filters:
            schema.add_field("content", DataType.TEXT, nullable=True, enable_analyzer=True, enable_match=True)
        else:
            schema.add_field("content", DataType.TEXT, nullable=True)
        for field in ("repo", "path", "revision"):
            schema.add_field(field, DataType.VARCHAR, max_length=256)

        for name in names:
            client.create_collection(
                collection_name=name, schema=schema, shards_num=1, consistency_level="Strong", timeout=60
            )
            for start in range(0, row_count, 2048):
                batch = rows[start : start + 2048]
                inserted = client.insert(collection_name=name, data=batch, timeout=60)
                assert inserted["insert_count"] == len(batch)
            client.flush(collection_name=name, timeout=60)

            indexes = client.prepare_index_params()
            indexes.add_index(field_name="vector", index_type="FLAT", metric_type="L2")
            if name == indexed_name:
                indexes.add_index(
                    field_name="content",
                    index_type="NGRAM",
                    index_name="content_ngram",
                    params={"min_gram": 3, "max_gram": 4},
                )
            client.create_index(collection_name=name, index_params=indexes, timeout=180)
            client.load_collection(collection_name=name, replica_number=1, timeout=180)
            deadline = time.monotonic() + 60
            while True:
                sealed = {
                    seg.segment_id: seg.num_rows
                    for seg in client.list_loaded_segments(name, timeout=10)
                    if seg.state == SegmentState.Sealed
                }
                persistent = {seg.segment_id for seg in client.list_persistent_segments(name, timeout=10)}
                if sum(sealed.values()) == row_count and sealed.keys() <= persistent:
                    break
                assert time.monotonic() < deadline, (name, row_count, sealed, persistent)
                time.sleep(0.5)
            actual_ids = visible_ids(client, name, expected_count=row_count, ignore_growing=True)
            assert actual_ids == sealed_ids, (name, len(actual_ids), row_count)

        self._wait_for_content_ngram(
            client, indexed_name, row_count, threshold, raw_name=raw_name, require_all_segments=size_case == "indexed"
        )

        foo123bar = detail("foo123bar", 1, 0, [(0, 9)])
        foo42bar = detail("foo42bar\n", 2, 7, [(0, 8)])
        foo999bar = detail("foo999bar", 3, 16, [(0, 9)])
        foo7bar = detail("xx foo7bar yy", 1, 0, [(3, 10)])
        foobar = detail("foobar", 1, 0, [(0, 6)])
        cases = [
            ('-e "foo.*bar"', {1001: [foo123bar], 1004: [foo42bar, foo999bar], 1007: [foo7bar], 1012: [foobar]}),
            ("-F -e literal.a.b", {1008: [detail("literal.a.b", 1, 0, [(0, 11)])]}),
            (
                '-e "foobaz|quux99"',
                {1006: [detail("foobaz", 1, 0, [(0, 6)])], 1010: [detail("quux99", 1, 0, [(0, 6)])]},
            ),
            ('-e "foo(123|42)bar"', {1001: [foo123bar], 1004: [foo42bar]}),
            ('-e "foo(123)?bar"', {1001: [foo123bar], 1012: [foobar]}),
            ('-e "(foo){2}"', {1009: [detail("foofoo", 1, 0, [(0, 6)])]}),
            ('-e "foo[47][0-9]?bar"', {1004: [foo42bar], 1007: [foo7bar]}),
            (
                "-i -e foo123",
                {
                    1001: [detail("foo123bar", 1, 0, [(0, 6)])],
                    1005: [detail("FOO123BAR", 1, 0, [(0, 6)])],
                    1013: [detail("foo123BAR", 1, 0, [(0, 6)])],
                },
            ),
            (
                '-e "(?i:foo)123BAR"',
                {
                    1005: [detail("FOO123BAR", 1, 0, [(0, 9)])],
                    1013: [detail("foo123BAR", 1, 0, [(0, 9)])],
                },
            ),
        ]
        for args, expected in cases:
            results = {}
            for name in names:
                log.info(f"Grep NGRAM query collection={name} args={args!r}")
                actual = client.grep(
                    collection_name=name,
                    text_field="content",
                    args=args,
                    filter="",
                    output_fields=FIELDS,
                    limit=100,
                    offset=0,
                    match_field="matches",
                    consistency_level="Strong",
                    timeout=60,
                )
                log.info(f"Grep NGRAM response collection={name} args={args!r} rows={actual!r}")
                results[name] = assert_results(actual, rows, expected, FIELDS)
            assert results[raw_name] == results[indexed_name], args

        if check_text_filters:
            fields = ["id", "content"]
            token_filter = 'TEXT_MATCH(content, "router")'
            candidates = client.query(
                collection_name=indexed_name,
                filter=token_filter,
                output_fields=["id"],
                limit=10,
                consistency_level="Strong",
                timeout=60,
            )
            assert_results(candidates, rows, {1014: [], 1016: []}, ["id"], match_field=None)

            router_hit = [detail("中文🙂 error", 2, 7, [(11, 16)])]
            all_hits = {1014: router_hit, 1015: [detail("worker error", 1, 0, [(7, 12)])]}
            for expr, expected in [("", all_hits), (token_filter, {1014: router_hit})]:
                actual = client.grep(
                    collection_name=indexed_name,
                    text_field="content",
                    args="-F -e error",
                    filter=expr,
                    output_fields=fields,
                    limit=10,
                    consistency_level="Strong",
                    timeout=60,
                )
                assert_results(actual, rows, expected, fields)

            for expr in ('content LIKE "%error%"', 'content =~ "error"', 'content !~ "error"'):
                with pytest.raises(MilvusException) as caught:
                    client.grep(
                        collection_name=indexed_name,
                        text_field="content",
                        args="-F -e error",
                        filter=expr,
                        output_fields=fields,
                        limit=10,
                        consistency_level="Strong",
                        timeout=60,
                    )
                assert caught.value.code == 1100, (expr, caught.value)
                assert "filter on text field (content) is not supported" in caught.value.message, (expr, caught.value)
                recovered = client.grep(
                    collection_name=indexed_name,
                    text_field="content",
                    args="-F -e error",
                    filter="",
                    output_fields=fields,
                    limit=10,
                    consistency_level="Strong",
                    timeout=60,
                )
                assert_results(recovered, rows, all_hits, fields)

    @pytest.mark.tags(CaseLabel.L1)
    @pytest.mark.parametrize("dtype", [DataType.VARCHAR, DataType.TEXT], ids=["VARCHAR", "TEXT"])
    def test_grep_short_and_broad_patterns_with_ngram(self, grep_client, request, dtype):
        """TC-L1-15. Keep matches from short, optional, and empty branches with a built NGRAM index."""
        client = grep_client
        threshold = self._ngram_threshold(request)
        row_count = max(2048, threshold)
        prefix = f"grep_l1_15_{dtype.name.lower()}_{uuid4().hex[:12]}"
        raw_name, indexed_name = f"{prefix}_raw", f"{prefix}_ngram"
        names = (raw_name, indexed_name)

        def drop_test_collections():
            try:
                client.drop_collection(collection_name=raw_name, timeout=60)
            finally:
                client.drop_collection(collection_name=indexed_name, timeout=60)

        request.addfinalizer(drop_test_collections)
        texts = {
            301: "foo",
            302: "x",
            303: "bar",
            304: "7",
            305: "foobar",
            306: "fo",
            307: "fooo",
            308: "f",
            309: "hello",
            310: "",
            311: None,
            312: "\n",
        }
        rows = [source_row(pk, texts.get(pk, "")) for pk in range(1, row_count + 1)]
        sealed_ids = {row["id"] for row in rows}
        schema = client.create_schema(auto_id=False, enable_dynamic_field=False)
        schema.add_field("id", DataType.INT64, is_primary=True)
        schema.add_field("vector", DataType.FLOAT_VECTOR, dim=4)
        if dtype == DataType.VARCHAR:
            schema.add_field("content", DataType.VARCHAR, max_length=65535, nullable=True)
        else:
            schema.add_field("content", DataType.TEXT, nullable=True)
        for field in ("repo", "path", "revision"):
            schema.add_field(field, DataType.VARCHAR, max_length=256)

        for name in names:
            client.create_collection(
                collection_name=name, schema=schema, shards_num=1, consistency_level="Strong", timeout=60
            )
            inserted = client.insert(collection_name=name, data=rows, timeout=60)
            assert inserted["insert_count"] == len(rows)
            client.flush(collection_name=name, timeout=60)
            indexes = client.prepare_index_params()
            indexes.add_index(field_name="vector", index_type="FLAT", metric_type="L2")
            if name == indexed_name:
                indexes.add_index(
                    field_name="content",
                    index_type="NGRAM",
                    index_name="content_ngram",
                    params={"min_gram": 3, "max_gram": 3},
                )
            client.create_index(collection_name=name, index_params=indexes, timeout=180)
            client.load_collection(collection_name=name, replica_number=1, timeout=180)
            confirm_state(client, name, rows, sealed_ids, wait=True)

        info = self._wait_for_content_ngram(client, indexed_name, row_count, threshold, raw_name=raw_name)
        assert info["min_gram"] == info["max_gram"] == "3", info

        foo = {
            301: [detail("foo", 1, 0, [(0, 3)])],
            305: [detail("foobar", 1, 0, [(0, 3)])],
            307: [detail("fooo", 1, 0, [(0, 3)])],
        }
        foobar = [detail("foobar", 1, 0, [(0, 6)])]
        blank_line = [detail("\n", 1, 0, [(0, 0)])]
        broad = {pk: [detail(texts[pk], 1, 0, [(0, len(texts[pk]))])] for pk in (301, 302, 303, 304, 306, 308, 309)}
        broad.update(
            {
                305: [detail("foobar", 1, 0, [(0, 3), (3, 6)])],
                307: [detail("fooo", 1, 0, [(0, 3), (3, 4)])],
                312: blank_line,
            }
        )
        with_empty = expected_literal(rows, "")
        with_empty.update(
            {
                301: foo[301],
                305: [detail("foobar", 1, 0, [(0, 3), (4, 4), (5, 5), (6, 6)])],
                307: [detail("fooo", 1, 0, [(0, 3), (4, 4)])],
            }
        )
        cases = [
            ('-e "foo|x"', {**foo, 302: [detail("x", 1, 0, [(0, 1)])]}),
            ('-e "foo|.*"', broad),
            ('-e "foo|[0-9]+"', {**foo, 304: [detail("7", 1, 0, [(0, 1)])]}),
            ('-e "foo(bar)?"', {**foo, 305: foobar}),
            ('-e "(foo)?bar"', {303: [detail("bar", 1, 0, [(0, 3)])], 305: foobar}),
            ('-e "foo*"', {**foo, 306: [detail("fo", 1, 0, [(0, 2)])], 307: [detail("fooo", 1, 0, [(0, 4)])]}),
            ('-e foo -e ""', with_empty),
        ]
        for args, expected in cases:
            results = {}
            for name in names:
                log.info(f"Grep NGRAM query collection={name} args={args!r}")
                actual = client.grep(
                    collection_name=name,
                    text_field="content",
                    args=args,
                    filter="",
                    output_fields=FIELDS,
                    limit=100,
                    offset=0,
                    match_field="matches",
                    consistency_level="Strong",
                    timeout=60,
                )
                log.info(f"Grep NGRAM response collection={name} args={args!r} rows={actual!r}")
                results[name] = assert_results(actual, rows, expected, FIELDS)
            assert results[raw_name] == results[indexed_name], args

    @pytest.mark.tags(CaseLabel.L1)
    @pytest.mark.parametrize("dtype", [DataType.VARCHAR, DataType.TEXT], ids=["VARCHAR", "TEXT"])
    @pytest.mark.parametrize("gram_size", [1, 3], ids=["gram-1", "gram-3"])
    def test_grep_case_unicode_and_boundaries_with_ngram(self, grep_client, request, dtype, gram_size):
        """TC-L1-16. Check original text and UTF-8 spans for case and boundary matches."""
        client = grep_client
        threshold = self._ngram_threshold(request)
        row_count = max(2048, threshold)
        prefix = f"grep_l1_16_{dtype.name.lower()}_g{gram_size}_{uuid4().hex[:12]}"
        raw_name, indexed_name = f"{prefix}_raw", f"{prefix}_ngram"
        names = (raw_name, indexed_name)

        def drop_test_collections():
            try:
                client.drop_collection(collection_name=raw_name, timeout=60)
            finally:
                client.drop_collection(collection_name=indexed_name, timeout=60)

        request.addfinalizer(drop_test_collections)
        texts = {
            1901: "error",
            1902: "ERROR",
            1903: "terror",
            1904: "error timeout",
            1905: "前error后",
            1906: "头🙂\n前 error 后",
            1907: "FOObar",
            1908: "FOOBAR",
            1909: "前中文🙂后",
            1910: "中文🙃",
            1911: "中🙂文",
            1912: "foo123bar",
            1913: "bar123foo",
            1914: "foo\nbar",
            1915: "error\nerror timeout",
            1951: "école",
            1952: "ÉCOLE",
            1953: "σ",
            1954: "ς",
            1955: "Σ",
            1956: "ж",
            1957: "Ж",
            1958: "错误 école ж",
            1959: "STRASSE",
            1960: "Straße",
            1961: "e\u0301",
            1962: "É é",
        }
        rows = [source_row(pk, texts.get(pk, "ordinary filler")) for pk in range(1, row_count + 1)]
        sealed_ids = {row["id"] for row in rows}
        schema = client.create_schema(auto_id=False, enable_dynamic_field=False)
        schema.add_field("id", DataType.INT64, is_primary=True)
        schema.add_field("vector", DataType.FLOAT_VECTOR, dim=4)
        if dtype == DataType.VARCHAR:
            schema.add_field("content", DataType.VARCHAR, max_length=65535)
        else:
            schema.add_field("content", DataType.TEXT)
        for field in ("repo", "path", "revision"):
            schema.add_field(field, DataType.VARCHAR, max_length=256)

        for name in names:
            client.create_collection(
                collection_name=name, schema=schema, shards_num=1, consistency_level="Strong", timeout=60
            )
            inserted = client.insert(collection_name=name, data=rows, timeout=60)
            assert inserted["insert_count"] == len(rows)
            client.flush(collection_name=name, timeout=60)
            indexes = client.prepare_index_params()
            indexes.add_index(field_name="vector", index_type="FLAT", metric_type="L2")
            if name == indexed_name:
                indexes.add_index(
                    field_name="content",
                    index_type="NGRAM",
                    index_name="content_ngram",
                    params={"min_gram": gram_size, "max_gram": gram_size},
                )
            client.create_index(collection_name=name, index_params=indexes, timeout=180)
            client.load_collection(collection_name=name, replica_number=1, timeout=180)
            confirm_state(client, name, rows, sealed_ids, wait=True)

        info = self._wait_for_content_ngram(client, indexed_name, row_count, threshold, raw_name=raw_name)
        assert info["min_gram"] == info["max_gram"] == str(gram_size), info

        accent = {
            1951: [detail("école", 1, 0, [(0, 2)])],
            1958: [detail("错误 école ж", 1, 0, [(7, 9)])],
            1962: [detail("É é", 1, 0, [(3, 5)])],
        }
        whole_word = {
            1901: [detail("error", 1, 0, [(0, 5)])],
            1904: [detail("error timeout", 1, 0, [(0, 5)])],
            1906: [detail("前 error 后", 2, 8, [(4, 9)])],
            1915: [detail("error\n", 1, 0, [(0, 5)]), detail("error timeout", 2, 6, [(0, 5)])],
        }
        sensitive_error = {
            **whole_word,
            1903: [detail("terror", 1, 0, [(1, 6)])],
            1905: [detail("前error后", 1, 0, [(3, 8)])],
        }
        cases = {
            1: [
                ("-s -e é", accent),
                (
                    "-i -e é",
                    {
                        **accent,
                        1952: [detail("ÉCOLE", 1, 0, [(0, 2)])],
                        1962: [detail("É é", 1, 0, [(0, 2), (3, 5)])],
                    },
                ),
                ("-s -e Σ", {1955: [detail("Σ", 1, 0, [(0, 2)])]}),
                (
                    "-i -e Σ",
                    {pk: [detail(texts[pk], 1, 0, [(0, 2)])] for pk in (1953, 1954, 1955)},
                ),
                ("-F -s -e Ж", {1957: [detail("Ж", 1, 0, [(0, 2)])]}),
                (
                    "-F -i -e Ж",
                    {
                        1956: [detail("ж", 1, 0, [(0, 2)])],
                        1957: [detail("Ж", 1, 0, [(0, 2)])],
                        1958: [detail("错误 école ж", 1, 0, [(14, 16)])],
                    },
                ),
            ],
            3: [
                ("-s -e error", sensitive_error),
                ("-i -e error", {**sensitive_error, 1902: [detail("ERROR", 1, 0, [(0, 5)])]}),
                (
                    "-i -e ÉCOLE",
                    {
                        1951: [detail("école", 1, 0, [(0, 6)])],
                        1952: [detail("ÉCOLE", 1, 0, [(0, 6)])],
                        1958: [detail("错误 école ж", 1, 0, [(7, 13)])],
                    },
                ),
                ('-F -i -e "错误 ÉCOLE Ж"', {1958: [detail("错误 école ж", 1, 0, [(0, 16)])]}),
                ("-i -e Straße", {1960: [detail("Straße", 1, 0, [(0, 7)])]}),
                ('-e "(?i:foo)bar"', {1907: [detail("FOObar", 1, 0, [(0, 6)])]}),
                ("-F -e 中文🙂", {1909: [detail("前中文🙂后", 1, 0, [(3, 13)])]}),
                ('-e "foo.*bar"', {1912: [detail("foo123bar", 1, 0, [(0, 9)])]}),
                ("-w -e error", whole_word),
                ("-x -e error", {1901: whole_word[1901], 1915: [detail("error\n", 1, 0, [(0, 5)])]}),
            ],
        }
        for args, expected in cases[gram_size]:
            results = {}
            for name in names:
                log.info(f"Grep NGRAM query collection={name} args={args!r}")
                actual = client.grep(
                    collection_name=name,
                    text_field="content",
                    args=args,
                    filter="",
                    output_fields=FIELDS,
                    limit=100,
                    offset=0,
                    match_field="matches",
                    consistency_level="Strong",
                    timeout=60,
                )
                log.info(f"Grep NGRAM response collection={name} args={args!r} rows={actual!r}")
                results[name] = assert_results(actual, rows, expected, FIELDS)
            assert results[raw_name] == results[indexed_name], args

    @pytest.mark.tags(CaseLabel.L2)
    @pytest.mark.parametrize("dtype", [DataType.VARCHAR, DataType.TEXT], ids=["VARCHAR", "TEXT"])
    def test_grep_complex_regex_with_and_without_ngram(self, grep_client, request, dtype):
        """TC-L2-02. Compare complex regex details against fixed truth with and without NGRAM."""
        client = grep_client
        texts = {
            101: "foo-timeout",
            102: "foo-error",
            103: "bar-timeout",
            104: "bar-error",
            105: "timeout error",
            106: "foo-bar",
            107: "error-foo",
            108: "foo\nerror",
            201: "prefixfoosuffix",
            202: "prefixbarsuffix",
            203: "prefixsuffix",
            204: "prefixbazsuffix",
            301: "中文🙂 FOO-timeout",
            302: "标题\nBAR-错误",
            303: "FOO-TIMEOUT",
            401: "header\nbar-error\nprefixsuffix",
            402: "foo-error prefixsuffix",
            501: "auth-read-transaction-status-failed",
            502: "cache-write-retry-transaction-status-timeout",
            503: "storage-open-transaction-status-timeout",
            504: "storage-close-retry-transaction-status-failed",
            505: "auth-open-transaction-status-failed",
            506: "cache-read-retries-transaction-status-timeout",
            507: "prefix auth-read-transaction-status-failed",
        }
        branch_args = '-e "(foo|bar).*(timeout|error)"'
        optional_args = '-e "prefix(foo|bar)?suffix"'
        branch_hits = {
            101: [detail(texts[101], 1, 0, [(0, 11)])],
            102: [detail(texts[102], 1, 0, [(0, 9)])],
            103: [detail(texts[103], 1, 0, [(0, 11)])],
            104: [detail(texts[104], 1, 0, [(0, 9)])],
            401: [detail("bar-error\n", 2, 7, [(0, 9)])],
            402: [detail(texts[402], 1, 0, [(0, 9)])],
        }
        optional_hits = {
            201: [detail(texts[201], 1, 0, [(0, 15)])],
            202: [detail(texts[202], 1, 0, [(0, 15)])],
            203: [detail(texts[203], 1, 0, [(0, 12)])],
            401: [detail("prefixsuffix", 3, 17, [(0, 12)])],
            402: [detail(texts[402], 1, 0, [(10, 22)])],
        }
        cases = [
            (branch_args, branch_hits),
            (optional_args, optional_hits),
            (
                '-e "(?i:foo|bar).*(错误|timeout)"',
                {
                    101: branch_hits[101],
                    103: branch_hits[103],
                    301: [detail(texts[301], 1, 0, [(11, 22)])],
                    302: [detail("BAR-错误", 2, 7, [(0, 10)])],
                },
            ),
            (
                f"{branch_args} {optional_args}",
                {
                    **branch_hits,
                    **optional_hits,
                    401: branch_hits[401] + optional_hits[401],
                    402: [detail(texts[402], 1, 0, [(0, 9), (10, 22)])],
                },
            ),
            (
                '-e "^((auth|cache)-(read|write)|storage-(open|close))(-retry)?-transaction-status-(failed|timeout)$"',
                {pk: [detail(texts[pk], 1, 0, [(0, len(texts[pk].encode("utf-8")))])] for pk in (501, 502, 503, 504)},
            ),
            ('-e "(foo|bar).*(queued|ready)"', {}),
        ]
        budget = self._grep_argument_budget(request)
        fitting_cases = []
        for args, expected in cases:
            size = len(args.encode("utf-8"))
            if size > budget:
                log.info(f"Skipping Grep pattern {args!r}: {size} bytes exceeds limit={budget}")
                continue
            fitting_cases.append((args, expected))
        if not fitting_cases:
            minimum = min(len(args.encode("utf-8")) for args, _ in cases)
            pytest.skip(f"TC-L2-02 requires at least {minimum} argument bytes, function.grep.maxArgumentBytes={budget}")

        # Reuse a pattern with known hits for lazy loading, padding and recovery.
        recovery_args, recovery_hits = next((args, hits) for args, hits in fitting_cases if hits)

        threshold = self._ngram_threshold(request)
        row_count = max(2048, threshold)
        prefix = f"grep_l2_02_{dtype.name.lower()}_{uuid4().hex[:12]}"
        raw_name, indexed_name = f"{prefix}_raw", f"{prefix}_ngram"
        names = (raw_name, indexed_name)

        def drop_test_collections():
            try:
                client.drop_collection(collection_name=raw_name, timeout=60)
            finally:
                client.drop_collection(collection_name=indexed_name, timeout=60)

        request.addfinalizer(drop_test_collections)
        rows = [source_row(pk, texts.get(pk, "ordinary filler")) for pk in range(1, row_count + 1)]
        sealed_ids = {row["id"] for row in rows}
        schema = client.create_schema(auto_id=False, enable_dynamic_field=False)
        schema.add_field("id", DataType.INT64, is_primary=True)
        schema.add_field("vector", DataType.FLOAT_VECTOR, dim=4)
        if dtype == DataType.VARCHAR:
            schema.add_field("content", DataType.VARCHAR, max_length=65535)
        else:
            schema.add_field("content", DataType.TEXT)
        for field in ("repo", "path", "revision"):
            schema.add_field(field, DataType.VARCHAR, max_length=256)
        vector_index = client.prepare_index_params()
        vector_index.add_index(field_name="vector", index_type="FLAT", metric_type="L2")
        for name in names:
            client.create_collection(
                collection_name=name, schema=schema, shards_num=1, consistency_level="Strong", timeout=60
            )
            inserted = client.insert(collection_name=name, data=rows, timeout=60)
            assert inserted["insert_count"] == row_count
            client.flush(collection_name=name, timeout=60)
            client.create_index(collection_name=name, index_params=vector_index, timeout=180)

        ngram = client.prepare_index_params()
        ngram.add_index(
            field_name="content",
            index_type="NGRAM",
            index_name="content_ngram",
            params={"min_gram": 3, "max_gram": 3},
        )
        client.create_index(collection_name=indexed_name, index_params=ngram, sync=True, timeout=180)

        for name in names:
            client.load_collection(collection_name=name, replica_number=1, timeout=180)
            assert client.get_load_state(collection_name=name, timeout=60)["state"] == LoadState.Loaded
            confirm_state(client, name, rows, sealed_ids, wait=True)
            ordinary = read_fixture_rows(client, name, expected_count=row_count, output_fields=FIELDS)
            assert_results(ordinary, rows, {pk: [] for pk in sealed_ids}, FIELDS, match_field=None)
        info = self._wait_for_content_ngram(
            client, indexed_name, row_count, threshold, raw_name=raw_name, warmup_args=recovery_args
        )
        assert info["min_gram"] == info["max_gram"] == "3", info

        for args, expected in fitting_cases:
            results = {}
            for name in names:
                actual = client.grep(
                    collection_name=name,
                    text_field="content",
                    args=args,
                    filter="",
                    output_fields=FIELDS,
                    limit=100,
                    offset=0,
                    match_field="matches",
                    consistency_level="Strong",
                    timeout=60,
                )
                log.info(f"Complex Grep collection={name} args={args!r} rows={actual!r}")
                results[name] = assert_results(actual, rows, expected, FIELDS)
            assert results[raw_name] == results[indexed_name], args

        # Spaces count toward the UTF-8 argument budget without changing the successful expression.
        oversized_args = recovery_args + " " * (budget + 1 - len(recovery_args.encode("utf-8")))
        actual_bytes = len(oversized_args.encode("utf-8"))
        assert actual_bytes == budget + 1, (actual_bytes, budget)
        log.info(f"Grep argument limit={budget} request_bytes={actual_bytes}")
        for args, error_code, reason in (
            ('-e "["', 2042, "invalid regex"),
            (oversized_args, 1102, f"grep arguments too large: actual={actual_bytes} bytes, limit={budget} bytes"),
        ):
            with pytest.raises(MilvusException) as caught:
                client.grep(
                    collection_name=indexed_name,
                    text_field="content",
                    args=args,
                    filter="",
                    output_fields=FIELDS,
                    limit=100,
                    offset=0,
                    match_field="matches",
                    consistency_level="Strong",
                    timeout=60,
                )
            error = caught.value
            log.info(f"Complex Grep rejected collection={indexed_name} code={error.code} message={error.message}")
            assert error.code == error_code and reason in error.message, error
            recovered = client.grep(
                collection_name=indexed_name,
                text_field="content",
                args=recovery_args,
                filter="",
                output_fields=FIELDS,
                limit=100,
                offset=0,
                match_field="matches",
                consistency_level="Strong",
                timeout=60,
            )
            log.info(f"Complex Grep recovery collection={indexed_name} args={recovery_args!r} rows={recovered!r}")
            assert_results(recovered, rows, recovery_hits, FIELDS)

    @pytest.mark.tags(CaseLabel.L2)
    def test_grep_small_pages_with_and_without_ngram(self, grep_client, request):
        """TC-L2-04. Compare ordered sparse and filtered pages with and without an NGRAM index."""
        client = grep_client
        rows = sparse_rows()
        for row in rows:
            if row["id"] in (255, 383):
                row["path"] = f"src/core/{row['id']}.py"
        for pk in range(388, 2048):
            content = "header\n中文 needle-unique 末" if pk == 1901 else "ordinary filler"
            path = f"src/core/{pk}.py" if pk % 2 == 0 else f"docs/{pk}.md"
            rows.append(source_row(pk, content, path=path))
        random.Random(20261111).shuffle(rows)
        assert len(rows) == len({row["id"] for row in rows}) == 2048

        raw_name, indexed_name = self._prepare_varchar_ngram_pair(
            client, request, rows, prefix="grep_l2_04", nullable=False
        )

        error_args = "-F -e error"
        all_hits = {
            128: [detail("error marker 128", 2, 8, [(0, 5)])],
            255: [detail("中error marker 255", 3, 9, [(3, 8)])],
            256: [detail("中中error marker 256", 4, 10, [(6, 11)])],
            383: [detail("中中中error marker 383", 5, 11, [(9, 14)])],
            384: [detail("中中中中error marker 384", 6, 12, [(12, 17)])],
        }
        unique_hit = {1901: [detail("中文 needle-unique 末", 2, 7, [(7, 20)])]}
        core_hits = {pk: all_hits[pk] for pk in (255, 383)}
        src_filter = 'repo == "demo" and path like "src/%"'
        core_filter = 'repo == "demo" and path like "src/core/%"'
        docs_filter = 'repo == "demo" and path like "docs/%"'
        cases = [
            ("unique", "-F -e needle-unique", "", 1, 0, unique_hit),
            ("first_match", error_args, "", 1, 0, all_hits),
            ("middle_page", error_args, "", 2, 1, all_hits),
            ("last_match", error_args, "", 2, 4, all_hits),
            ("all_matches", error_args, "", 10, 0, all_hits),
            ("exact_end", error_args, "", 1, 5, all_hits),
            ("beyond_end", error_args, "", 1, 6, all_hits),
            ("filter_all", error_args, src_filter, 2, 1, all_hits),
            ("filter_core_full", error_args, core_filter, 2, 0, core_hits),
            ("filter_core_page", error_args, core_filter, 2, 1, core_hits),
            ("filter_no_hits", error_args, docs_filter, 2, 0, {}),
        ]
        for label, args, filter_expr, limit, offset, eligible in cases:
            results = {}
            for name in (raw_name, indexed_name):
                actual = client.grep(
                    collection_name=name,
                    text_field="content",
                    args=args,
                    filter=filter_expr,
                    output_fields=FIELDS,
                    limit=limit,
                    offset=offset,
                    match_field="matches",
                    consistency_level="Strong",
                    timeout=60,
                )
                results[name] = assert_results(actual, rows, eligible, FIELDS, limit=limit, offset=offset)
                log.info(
                    f"Grep NGRAM pagination result collection={name} case={label} args={args!r} "
                    f"filter={filter_expr!r} limit={limit} offset={offset} rows={results[name]!r}"
                )
            assert results[raw_name] == results[indexed_name], label

    @pytest.mark.tags(CaseLabel.L2)
    def test_grep_long_varchar_with_null_and_empty_with_and_without_ngram(self, grep_client, request):
        """TC-L2-05. Check complete long VARCHAR results alongside short, NULL, and empty values."""
        client = grep_client
        marker = "grep-marker"
        marker_bytes = marker.encode("utf-8")
        short_text = "ok grep-marker"
        single_line = marker + "a" * (32768 - len(marker)) + marker + "b" * (65535 - 32768 - 2 * len(marker)) + marker
        first_line = "头🙂 grep-marker"
        # Keep 61,440 bytes while including three consecutive nonmatching lines.
        middle_line = "m" * 30720 + "中 grep-marker" + "n" * 30647
        last_line = "尾🙂 grep-marker"
        multi_line = "\n".join((first_line, "", "line 3 no match", "", middle_line, last_line))
        assert len(single_line.encode("utf-8")) == 65535
        assert len(multi_line.encode("utf-8")) == 61440
        filler = "ordinary filler"
        rows = []
        cases = []
        rng = random.Random(20261111)
        for repo, base, row_count, target_bytes in (
            ("size_192_kib", 1000, 682, 192 * 1024),
            ("size_256_kib", 2000, 683, 256 * 1024),
            ("size_320_kib", 3000, 683, 320 * 1024),
        ):
            # Keep matching text at both ends in insertion order and in PK order.
            late_pk = base + row_count
            samples = [
                source_row(base + 1, short_text, repo=repo),
                source_row(base + 2, single_line, repo=repo),
                source_row(base + 3, filler, repo=repo),
                source_row(base + 4, None, repo=repo),
                source_row(base + 5, "", repo=repo),
                source_row(late_pk, multi_line, repo=repo),
            ]
            # In the 320 KiB group, reserve 64 bytes beyond the probe budget for the crossing row.
            # The remaining suffix is 672 six-byte fillers and the 61,440-byte final hit.
            crosses_budget = repo == "size_320_kib"
            short_filler = "filler" if crosses_budget else filler
            short_fillers = [source_row(pk, short_filler, repo=repo) for pk in range(base + 10, late_pk)]
            if crosses_budget:
                crossing_text = marker + "x" * 43 + marker
                short_fillers[0]["content"] = crossing_text
            short_and_match_bytes = sum(
                len(row["content"].encode("utf-8")) for row in samples + short_fillers if row["content"] is not None
            )
            long_filler_size, remainder = divmod(target_bytes - short_and_match_bytes, 4)
            assert 0 < long_filler_size < 65535
            long_fillers = [
                source_row(base + 6 + i, "z" * (long_filler_size + (i < remainder)), repo=repo) for i in range(4)
            ]
            if crosses_budget:
                # Keep the same first ten records in insertion and primary-key order.
                prefix = samples[:-1] + long_fillers + [short_fillers[0]]
                middle = short_fillers[1:]
            else:
                prefix = samples[:2]
                middle = samples[2:-1] + long_fillers + short_fillers
            rng.shuffle(middle)
            group = [*prefix, *middle, samples[-1]]
            total_bytes = sum(len(row["content"].encode("utf-8")) for row in group if row["content"] is not None)
            assert len(group) == row_count and total_bytes == target_bytes
            rows.extend(group)
            expected = {
                base + 1: [detail(short_text, 1, 0, [(3, 14)])],
                base + 2: [detail(single_line, 1, 0, [(0, 11), (32768, 32779), (65524, 65535)])],
                late_pk: [
                    detail(first_line + "\n", 1, 0, [(8, 19)]),
                    detail(middle_line + "\n", 5, 38, [(30724, 30735)]),
                    detail(last_line, 6, 61421, [(8, 19)]),
                ],
            }
            if crosses_budget:
                # At limit=100 the byte cap must be reached before the 200-row cap.
                budget = 256 * 1024
                for ordered in (group, sorted(group, key=lambda row: row["id"])):
                    before = sum(len((row["content"] or "").encode("utf-8")) for row in ordered[:9])
                    crossing = ordered[9]
                    assert before == budget - 1, before
                    assert crossing["id"] == 3010 and crossing["content"] == crossing_text
                    assert before + len(crossing_text.encode("utf-8")) == budget + 64
                expected[3010] = [detail(crossing_text, 1, 0, [(0, 11), (54, 65)])]
            cases.append((repo, f'repo == "{repo}"', expected))
            log.info(
                f"Grep long VARCHAR fixture repo={repo} rows={row_count} "
                f"source_bytes={total_bytes} long_filler_bytes="
                f"{[len(row['content']) for row in long_fillers]} null_id={base + 4} empty_id={base + 5}"
            )
        assert len(rows) == len({row["id"] for row in rows}) == 2048
        matched_ids = {pk for _, _, expected in cases for pk in expected}
        source_bytes = {row["id"]: row["content"].encode("utf-8") for row in rows if row["id"] in matched_ids}
        source_sha256 = {pk: hashlib.sha256(value).hexdigest() for pk, value in source_bytes.items()}

        raw_name, indexed_name = self._prepare_varchar_ngram_pair(
            client, request, rows, prefix="grep_l2_05", nullable=True
        )

        for repo, filter_expr, expected in cases:
            results = {}
            for name in (raw_name, indexed_name):
                actual = client.grep(
                    collection_name=name,
                    text_field="content",
                    args="-F -e grep-marker",
                    filter=filter_expr,
                    output_fields=FIELDS,
                    limit=100,
                    offset=0,
                    match_field="matches",
                    consistency_level="Strong",
                    timeout=60,
                )
                actual_ids = [row["id"] for row in actual]
                assert len(actual_ids) == len(expected) and set(actual_ids) == set(expected), actual_ids
                evidence = {}
                for row in actual:
                    pk = row["id"]
                    value = row["content"].encode("utf-8")
                    wanted = source_bytes[pk]
                    assert len(value) == len(wanted), (name, repo, pk, len(value), len(wanted))
                    sha256 = hashlib.sha256(value).hexdigest()
                    assert sha256 == source_sha256[pk], (name, repo, pk, sha256, source_sha256[pk])
                    assert value == wanted, (name, repo, pk)
                    coordinates = []
                    for hit in row["matches"]["items"]:
                        line_start = hit["absolute_offset"]
                        spans = list(zip(hit["starts"], hit["ends"], strict=True))
                        for start, end in spans:
                            assert value[line_start + start : line_start + end] == marker_bytes
                        coordinates.append((hit["line_number"], line_start, spans))
                    evidence[pk] = {"bytes": len(value), "sha256": sha256, "coordinates": coordinates}
                results[name] = assert_results(actual, rows, expected, FIELDS)
                log.info(
                    f"Grep long VARCHAR result collection={name} repo={repo} filter={filter_expr!r} rows={evidence}"
                )
            assert results[raw_name] == results[indexed_name], repo


class TestMilvusClientGrepIndexStateIndependent(GrepNgramBase):
    @pytest.mark.tags(CaseLabel.L2)
    @pytest.mark.parametrize("dtype", [DataType.VARCHAR, DataType.TEXT], ids=["VARCHAR", "TEXT"])
    def test_grep_data_and_index_state_transitions(self, grep_client, request, dtype):
        """TC-L2-03. Check exact results through flush, index creation, another insert, and index drop."""
        client = grep_client
        threshold = self._ngram_threshold(request)
        row_count = max(2048, threshold)
        name = f"grep_l2_03_{dtype.name.lower()}_{uuid4().hex[:12]}"
        old_texts = {
            101: "header\nerror old",
            102: "x",
            103: "id=17",
            104: "begin old end",
            105: "ERROR only",
            106: "begin\nend",
        }
        new_texts = {
            201: "头🙂\n前 error 新",
            202: "a x z",
            203: "id=930 code=8",
            204: "header\nbegin 新 end",
            205: "ordinary note",
            206: "end begin",
        }
        base_rows = [source_row(pk, text, repo="initial") for pk, text in old_texts.items()]
        # Replace the final filler with a match for all four patterns.
        late_pk = 1000 + row_count - len(old_texts) - 1
        late_text = "begin error x 42 end"
        base_rows.extend(source_row(pk, "ordinary filler") for pk in range(1000, late_pk))
        base_rows.append(source_row(late_pk, late_text, repo="initial"))
        extra_rows = [source_row(pk, text, repo="appended") for pk, text in new_texts.items()]
        all_rows = base_rows + extra_rows
        base_ids = {row["id"] for row in base_rows}
        assert len(base_rows) == len(base_ids) == row_count
        cases = [
            (
                "-F -e error",
                {
                    101: [detail("error old", 2, 7, [(0, 5)])],
                    201: [detail("前 error 新", 2, 8, [(4, 9)])],
                    late_pk: [detail(late_text, 1, 0, [(6, 11)])],
                },
            ),
            (
                "-F -e x",
                {
                    102: [detail(old_texts[102], 1, 0, [(0, 1)])],
                    202: [detail(new_texts[202], 1, 0, [(2, 3)])],
                    late_pk: [detail(late_text, 1, 0, [(12, 13)])],
                },
            ),
            (
                '-e "[0-9]+"',
                {
                    103: [detail(old_texts[103], 1, 0, [(3, 5)])],
                    203: [detail(new_texts[203], 1, 0, [(3, 6), (12, 13)])],
                    late_pk: [detail(late_text, 1, 0, [(14, 16)])],
                },
            ),
            (
                '-e "begin.*end"',
                {
                    104: [detail(old_texts[104], 1, 0, [(0, 13)])],
                    204: [detail("begin 新 end", 2, 7, [(0, 13)])],
                    late_pk: [detail(late_text, 1, 0, [(0, 20)])],
                },
            ),
        ]
        schema = client.create_schema(auto_id=False, enable_dynamic_field=False)
        schema.add_field("id", DataType.INT64, is_primary=True)
        schema.add_field("vector", DataType.FLOAT_VECTOR, dim=4)
        if dtype == DataType.VARCHAR:
            schema.add_field("content", DataType.VARCHAR, max_length=65535)
        else:
            schema.add_field("content", DataType.TEXT)
        for field in ("repo", "path", "revision"):
            schema.add_field(field, DataType.VARCHAR, max_length=256)
        register_collection_cleanup(request, client, name)
        client.create_collection(
            collection_name=name, schema=schema, shards_num=1, consistency_level="Strong", timeout=60
        )
        vector_index = client.prepare_index_params()
        vector_index.add_index(field_name="vector", index_name="vector", index_type="FLAT", metric_type="L2")
        client.create_index(collection_name=name, index_params=vector_index, timeout=180)
        client.load_collection(collection_name=name, replica_number=1, timeout=180)
        inserted = client.insert(collection_name=name, data=base_rows, timeout=60)
        assert inserted["insert_count"] == row_count

        stages = (
            ("growing_no_ngram", base_rows, set(), False),
            ("sealed_no_ngram", base_rows, base_ids, False),
            ("sealed_ngram", base_rows, base_ids, True),
            ("mixed_ngram", all_rows, base_ids, True),
            ("after_drop_ngram", all_rows, None, False),
        )
        comparisons = {
            "sealed_no_ngram": "growing_no_ngram",
            "sealed_ngram": "sealed_no_ngram",
            "after_drop_ngram": "mixed_ngram",
        }
        by_stage = {}
        for stage, current_rows, expected_sealed, has_ngram in stages:
            if stage == "sealed_no_ngram":
                client.flush(collection_name=name, timeout=60)
            if stage == "mixed_ngram":
                inserted = client.insert(collection_name=name, data=extra_rows, timeout=60)
                assert inserted["insert_count"] == len(extra_rows)
            if stage in ("sealed_ngram", "after_drop_ngram"):
                client.release_collection(collection_name=name, timeout=60)
                deadline = time.monotonic() + 60
                while True:
                    load_state = client.get_load_state(collection_name=name, timeout=10)
                    if load_state["state"] == LoadState.NotLoad:
                        break
                    assert time.monotonic() < deadline, load_state
                    time.sleep(1)
                if stage == "sealed_ngram":
                    text_index = client.prepare_index_params()
                    text_index.add_index(
                        field_name="content",
                        index_type="NGRAM",
                        index_name="content_ngram",
                        params={"min_gram": 3, "max_gram": 3},
                    )
                    client.create_index(collection_name=name, index_params=text_index, sync=True, timeout=180)
                else:
                    client.drop_index(collection_name=name, index_name="content_ngram", timeout=60)
                client.load_collection(collection_name=name, replica_number=1, timeout=180)

            load_state = client.get_load_state(collection_name=name, timeout=60)
            assert load_state["state"] == LoadState.Loaded, load_state
            content_indexes = client.list_indexes(collection_name=name, field_name="content", timeout=60)
            assert content_indexes == (["content_ngram"] if has_ngram else []), content_indexes
            assert client.list_indexes(collection_name=name, field_name="vector", timeout=60) == ["vector"]
            current_ids = {row["id"] for row in current_rows}
            all_visible = read_fixture_rows(client, name, expected_count=len(current_ids), output_fields=["id"])
            assert len(all_visible) == len(current_ids) and {row["id"] for row in all_visible} == current_ids
            # After reload the six appended rows may have sealed; the original batch must still be Sealed.
            required_sealed = base_ids if expected_sealed is None else expected_sealed
            previous_layout = None
            deadline = time.monotonic() + 60
            while True:
                sealed_only = read_fixture_rows(
                    client, name, expected_count=len(current_ids), output_fields=["id"], ignore_growing=True
                )
                actual_sealed = {row["id"] for row in sealed_only}
                loaded = {
                    segment.segment_id: segment.num_rows
                    for segment in client.list_loaded_segments(collection_name=name, timeout=60)
                    if segment.state == SegmentState.Sealed
                }
                flushed = {
                    segment.segment_id
                    for segment in client.list_persistent_segments(
                        collection_name=name, states=[ClientSegmentState.Flushed], timeout=60
                    )
                }
                sealed_rows = sum(loaded.values())
                layout_confirmed = set(loaded) <= flushed and (bool(loaded) or not flushed)
                counts_agree = len(sealed_only) == len(actual_sealed) == sealed_rows
                if layout_confirmed and counts_agree and required_sealed <= actual_sealed <= current_ids:
                    if expected_sealed is None or actual_sealed == expected_sealed:
                        break
                    # Two matching layout samples bracket this Query and confirm that Growing rows sealed early.
                    if previous_layout == (loaded, flushed):
                        pytest.skip(
                            f"Growing data sealed before {stage} in {name}: "
                            f"expected {len(required_sealed)} Sealed rows, observed {sealed_rows}; "
                            f"newly sealed IDs (first 10)={sorted(actual_sealed - required_sealed)[:10]}, loaded={loaded}"
                        )
                if time.monotonic() >= deadline:
                    allowed_ids = current_ids if expected_sealed is None else expected_sealed
                    pytest.fail(
                        f"Sealed state mismatch for {name} at {stage}: required={len(required_sealed)}, "
                        f"loaded rows={sealed_rows}, query rows={len(sealed_only)}, unique IDs={len(actual_sealed)}, "
                        f"missing IDs (first 10)={sorted(required_sealed - actual_sealed)[:10]}, "
                        f"unexpected IDs (first 10)={sorted(actual_sealed - allowed_ids)[:10]}, "
                        f"loaded segments={loaded}, flushed segment IDs={sorted(flushed)}"
                    )
                previous_layout = (loaded, flushed)
                time.sleep(1)
            if has_ngram:
                # The six newly appended Growing rows are visible but not part of the Sealed index.
                info = self._wait_for_content_ngram(client, name, len(base_ids), threshold)
                assert info["min_gram"] == info["max_gram"] == "3", info
            log.info(
                f"Grep state transition collection={name} stage={stage} content_indexes={content_indexes} "
                f"visible={len(current_ids)} sealed={len(actual_sealed)} growing={len(current_ids - actual_sealed)} "
                f"sealed_segments={loaded} sealed_witnesses={sorted((set(old_texts) | set(new_texts)) & actual_sealed)}"
            )

            stage_results = {}
            for args, expected_all in cases:
                expected = {pk: hits for pk, hits in expected_all.items() if pk in current_ids}
                actual = client.grep(
                    collection_name=name,
                    text_field="content",
                    args=args,
                    filter="",
                    output_fields=FIELDS,
                    limit=100,
                    offset=0,
                    match_field="matches",
                    consistency_level="Strong",
                    timeout=60,
                )
                stage_results[args] = assert_results(actual, current_rows, expected, FIELDS)
                log.info(f"Grep state transition result collection={name} stage={stage} args={args!r} rows={actual!r}")
            reference_stage = comparisons.get(stage)
            if reference_stage is not None:
                assert stage_results == by_stage[reference_stage], (stage, reference_stage)
            by_stage[stage] = stage_results


class TestMilvusClientGrepMaxCountSealedAndGrowing(GrepNgramBase):
    """Match-line limits in growing, sealed, and indexed sealed collections."""

    @pytest.mark.tags(CaseLabel.L1)
    @pytest.mark.parametrize("dtype", [DataType.VARCHAR, DataType.TEXT], ids=["VARCHAR", "TEXT"])
    @pytest.mark.parametrize("state", ["growing", "sealed", "sealed-ngram"])
    def test_grep_max_count_and_record_pagination(self, grep_client, request, dtype, state):
        """TC-L1-17. Cap matching lines per record and paginate matching records."""
        client = grep_client
        name = f"grep_l1_17_{dtype.name.lower()}_{state.replace('-', '_')}_{uuid4().hex[:12]}"

        def drop_test_collection():
            if client.has_collection(collection_name=name, timeout=60):
                client.drop_collection(collection_name=name, timeout=60)

        request.addfinalizer(drop_test_collection)
        texts = {
            401: "error error\ninfo\nerror\nerror",
            402: "info\nerror\nerror error",
            403: "error\nerror\nerror",
            404: "info only",
        }
        if state == "growing":
            rows = [source_row(pk, content) for pk, content in texts.items()]
        else:
            threshold = self._ngram_threshold(request) if state == "sealed-ngram" else 0
            row_count = max(2048, threshold)
            rows = [source_row(pk, texts.get(pk, "ordinary filler")) for pk in range(1, row_count + 1)]

        schema = client.create_schema(auto_id=False, enable_dynamic_field=False)
        schema.add_field("id", DataType.INT64, is_primary=True)
        schema.add_field("vector", DataType.FLOAT_VECTOR, dim=4)
        schema.add_field("content", dtype, **({"max_length": 65535} if dtype == DataType.VARCHAR else {}))
        for field in ("repo", "path", "revision"):
            schema.add_field(field, DataType.VARCHAR, max_length=256)
        client.create_collection(
            collection_name=name, schema=schema, shards_num=1, consistency_level="Strong", timeout=60
        )

        sealed_ids = set()
        if state != "growing":
            inserted = client.insert(collection_name=name, data=rows, timeout=60)
            assert inserted["insert_count"] == len(rows)
            client.flush(collection_name=name, timeout=60)
            sealed_ids = {row["id"] for row in rows}
        indexes = client.prepare_index_params()
        indexes.add_index(field_name="vector", index_type="FLAT", metric_type="L2")
        if state == "sealed-ngram":
            indexes.add_index(
                field_name="content",
                index_type="NGRAM",
                index_name="content_ngram",
                params={"min_gram": 3, "max_gram": 3},
            )
        client.create_index(collection_name=name, index_params=indexes, timeout=180)
        client.load_collection(collection_name=name, replica_number=1, timeout=180)
        if state == "growing":
            inserted = client.insert(collection_name=name, data=rows, timeout=60)
            assert inserted["insert_count"] == len(rows)
        confirm_state(client, name, rows, sealed_ids, wait=True)

        if state == "sealed-ngram":
            info = self._wait_for_content_ngram(client, name, len(rows), threshold)
            assert info["min_gram"] == info["max_gram"] == "3", info
        else:
            assert client.list_indexes(collection_name=name, field_name="content", timeout=60) == []

        all_matches = {
            401: [
                detail("error error\n", 1, 0, [(0, 5), (6, 11)]),
                detail("error\n", 3, 17, [(0, 5)]),
                detail("error", 4, 23, [(0, 5)]),
            ],
            402: [
                detail("error\n", 2, 5, [(0, 5)]),
                detail("error error", 3, 11, [(0, 5), (6, 11)]),
            ],
            403: [
                detail("error\n", 1, 0, [(0, 5)]),
                detail("error\n", 2, 6, [(0, 5)]),
                detail("error", 3, 12, [(0, 5)]),
            ],
        }
        capped = {count: {pk: lines[:count] for pk, lines in all_matches.items()} for count in (1, 2)}
        capped[0] = {}
        capped[None] = all_matches
        cases = [
            ("-F -e error", None, 100, 0),
            ("-F -m 0 -e error", 0, 100, 0),
            # A zero line cap returns an empty result before regex compilation.
            ("-m 0 -e '['", 0, 100, 0),
            ("-F -m 1 -e error", 1, 100, 0),
            ("-F -m 2 -e error", 2, 100, 0),
            ("-F -m2 -e error", 2, 100, 0),
            ("-F --max-count=2 -e error", 2, 100, 0),
            ("-F --max-count 2 -e error", 2, 100, 0),
            ("-F -m 1 -m 2 -e error", 2, 100, 0),
            ("-F -m 2 -m 1 -e error", 1, 100, 0),
            ("-F -m 1 -e error", 1, 2, 0),
            ("-F -m 1 -e error", 1, 2, 1),
            ("-F -m 2 -e error", 2, 2, 2),
            ("-F -m 1 -e error", 1, 2, 3),
        ]
        for args, max_count, limit, offset in cases:
            grep_rows = client.grep(
                collection_name=name,
                text_field="content",
                args=args,
                filter="",
                output_fields=FIELDS,
                limit=limit,
                offset=offset,
                match_field="matches",
                consistency_level="Strong",
                timeout=60,
            )
            chain = FunctionChain(FunctionChainStage.QUERY_SCAN, name="grep", output_columns=["matches"])
            chain.grep("content", arguments=args, output="matches")
            query_rows = client.query(
                collection_name=name,
                filter="",
                output_fields=FIELDS,
                limit=limit,
                offset=offset,
                function_chains=chain,
                consistency_level="Strong",
                timeout=60,
            )
            log.info(
                f"Grep max-count collection={name} args={args!r} limit={limit} offset={offset} "
                f"grep={list(grep_rows)!r} query={list(query_rows)!r}"
            )
            expected = capped[max_count]
            grep_by_id = assert_results(grep_rows, rows, expected, FIELDS, limit=limit, offset=offset)
            query_by_id = assert_results(query_rows, rows, expected, FIELDS, limit=limit, offset=offset)
            assert grep_by_id == query_by_id

        for max_count in (1, 2, 0):
            args = f"-F -m {max_count} -e error"
            chain = FunctionChain(FunctionChainStage.QUERY_SCAN, name="grep", output_columns=[])
            chain.grep("content", arguments=args, output="matches")
            query_rows = client.query(
                collection_name=name,
                filter="",
                output_fields=FIELDS,
                limit=100,
                offset=0,
                function_chains=chain,
                consistency_level="Strong",
                timeout=60,
            )
            log.info(f"Grep max-count no details collection={name} args={args!r} query={list(query_rows)!r}")
            assert_results(query_rows, rows, capped[max_count], FIELDS, match_field=None)

        with pytest.raises(MilvusException) as grep_error:
            client.grep(
                collection_name=name,
                text_field="content",
                args="-m 1 -e '['",
                filter="",
                output_fields=FIELDS,
                limit=100,
                offset=0,
                match_field="matches",
                consistency_level="Strong",
                timeout=60,
            )
        chain = FunctionChain(FunctionChainStage.QUERY_SCAN, name="grep", output_columns=["matches"])
        chain.grep("content", arguments="-m 1 -e '['", output="matches")
        with pytest.raises(MilvusException) as query_error:
            client.query(
                collection_name=name,
                filter="",
                output_fields=FIELDS,
                limit=100,
                offset=0,
                function_chains=chain,
                consistency_level="Strong",
                timeout=60,
            )
        for entry, error in (("grep", grep_error.value), ("query", query_error.value)):
            log.info(f"Grep max-count invalid regex collection={name} entry={entry} code={error.code} {error.message}")
            assert not isinstance(error, ParamError), error
            assert error.code == 2042 and "invalid regex" in error.message, error
        confirm_state(client, name, rows, sealed_ids)


class TestMilvusClientGrepMaxCountIndependent(GrepBase):
    """Numeric max-count boundaries on a small, visible text collection."""

    @pytest.mark.tags(CaseLabel.L1)
    def test_grep_max_count_argument_boundaries_and_recovery(self, grep_client, request):
        """TC-L1-18. Check exact uint64 boundaries, token parsing, and recovery through both SDK entries."""
        client = grep_client
        name = f"grep_l1_18_{uuid4().hex[:12]}"

        def drop_test_collection():
            if client.has_collection(collection_name=name, timeout=60):
                client.drop_collection(collection_name=name, timeout=60)

        request.addfinalizer(drop_test_collection)
        rows = [
            source_row(501, "error error\ninfo\nerror\nerror"),
            source_row(502, "ERROR\nerror\nERROR"),
            source_row(503, "flag -m here"),
            source_row(504, "ordinary"),
        ]
        schema = client.create_schema(auto_id=False, enable_dynamic_field=False)
        schema.add_field("id", DataType.INT64, is_primary=True)
        schema.add_field("vector", DataType.FLOAT_VECTOR, dim=4)
        schema.add_field("content", DataType.VARCHAR, max_length=65535)
        for field in ("repo", "path", "revision"):
            schema.add_field(field, DataType.VARCHAR, max_length=256)
        client.create_collection(
            collection_name=name, schema=schema, shards_num=1, consistency_level="Strong", timeout=60
        )
        indexes = client.prepare_index_params()
        indexes.add_index(field_name="vector", index_type="FLAT", metric_type="L2")
        client.create_index(collection_name=name, index_params=indexes, timeout=60)
        client.load_collection(collection_name=name, replica_number=1, timeout=60)
        inserted = client.insert(collection_name=name, data=rows, timeout=60)
        assert inserted["insert_count"] == len(rows)

        first_501 = detail("error error\n", 1, 0, [(0, 5), (6, 11)])
        third_501 = detail("error\n", 3, 17, [(0, 5)])
        second_502 = detail("error\n", 2, 6, [(0, 5)])
        one_line = {501: [first_501], 502: [second_502]}
        two_lines = {501: [first_501, third_501], 502: [second_502]}
        all_lines = {501: [first_501, third_501, detail("error", 4, 23, [(0, 5)])], 502: [second_502]}
        folded_two_lines = {
            **two_lines,
            502: [detail("ERROR\n", 1, 0, [(0, 5)]), second_502],
        }
        valid_cases = [
            ("-e error", all_lines),
            ("-m 0 -e error", {}),
            ("-m 1 -e error", one_line),
            ("-m +1 -e error", one_line),
            ("-m 2 -e error", two_lines),
            ("-m 18446744073709551615 -e error", all_lines),
            ("-im2 -e error", folded_two_lines),
            ("-i -m 2 -e error", folded_two_lines),
            ("-e -m", {503: [detail("flag -m here", 1, 0, [(5, 7)])]}),
        ]
        for args, expected in valid_cases:
            grep_rows = client.grep(
                collection_name=name,
                text_field="content",
                args=args,
                filter="",
                output_fields=FIELDS,
                limit=100,
                offset=0,
                match_field="matches",
                consistency_level="Strong",
                timeout=60,
            )
            chain = FunctionChain(FunctionChainStage.QUERY_SCAN, name="grep", output_columns=["matches"])
            chain.grep("content", arguments=args, output="matches")
            query_rows = client.query(
                collection_name=name,
                filter="",
                output_fields=FIELDS,
                limit=100,
                offset=0,
                function_chains=chain,
                consistency_level="Strong",
                timeout=60,
            )
            log.info(f"Grep max-count valid args={args!r} grep={list(grep_rows)!r} query={list(query_rows)!r}")
            assert_results(grep_rows, rows, expected, FIELDS)
            assert_results(query_rows, rows, expected, FIELDS)

        invalid_count = "grep max-count must be an unsigned decimal integer in [0, 18446744073709551615]"
        invalid_cases = [
            ("-e error -m", 1101, "grep option -m requires a count"),
            ("-e error --max-count", 1101, "grep option --max-count requires a count"),
            (
                "--max-count=18446744073709551616 -e error",
                1100,
                f'{invalid_count}, got "18446744073709551616"',
            ),
            ('-m "" -e error', 1100, f'{invalid_count}, got ""'),
            ("--max-count= -e error", 1100, f'{invalid_count}, got ""'),
            ("-m -1 -e error", 1100, f'{invalid_count}, got "-1"'),
            ("-m ++1 -e error", 1100, f'{invalid_count}, got "++1"'),
            ("-m 1.5 -e error", 1100, f'{invalid_count}, got "1.5"'),
            ("-m abc -e error", 1100, f'{invalid_count}, got "abc"'),
            ("-m 0x10 -e error", 1100, f'{invalid_count}, got "0x10"'),
            ("-e error -m -e", 1100, f'{invalid_count}, got "-e"'),
        ]
        for args, expected_code, expected_reason in invalid_cases:
            try:
                client.grep(
                    collection_name=name,
                    text_field="content",
                    args=args,
                    filter="",
                    output_fields=FIELDS,
                    limit=100,
                    offset=0,
                    match_field="matches",
                    consistency_level="Strong",
                    timeout=60,
                )
            except MilvusException as error:
                log.info(f"Grep max-count rejected args={args!r} entry=grep code={error.code} {error.message}")
                assert not isinstance(error, ParamError), error
                assert error.code == expected_code, error
                assert expected_reason in error.message, error
                assert error.is_input_error and not error.retriable, error
            else:
                pytest.fail(f"grep accepted {args!r}; expected server error {expected_code}")

            grep_rows = client.grep(
                collection_name=name,
                text_field="content",
                args="-m 1 -e error",
                filter="",
                output_fields=FIELDS,
                limit=100,
                offset=0,
                match_field="matches",
                consistency_level="Strong",
                timeout=60,
            )
            log.info(f"Grep max-count recovery after={args!r} entry=grep rows={list(grep_rows)!r}")
            assert_results(grep_rows, rows, one_line, FIELDS)

            chain = FunctionChain(FunctionChainStage.QUERY_SCAN, name="grep", output_columns=["matches"])
            chain.grep("content", arguments=args, output="matches")
            try:
                client.query(
                    collection_name=name,
                    filter="",
                    output_fields=FIELDS,
                    limit=100,
                    offset=0,
                    function_chains=chain,
                    consistency_level="Strong",
                    timeout=60,
                )
            except MilvusException as error:
                log.info(f"Grep max-count rejected args={args!r} entry=query code={error.code} {error.message}")
                assert not isinstance(error, ParamError), error
                assert error.code == expected_code, error
                assert expected_reason in error.message, error
                assert error.is_input_error and not error.retriable, error
            else:
                pytest.fail(f"query accepted {args!r}; expected server error {expected_code}")

            recovery_chain = FunctionChain(FunctionChainStage.QUERY_SCAN, name="grep", output_columns=["matches"])
            recovery_chain.grep("content", arguments="-m 1 -e error", output="matches")
            query_rows = client.query(
                collection_name=name,
                filter="",
                output_fields=FIELDS,
                limit=100,
                offset=0,
                function_chains=recovery_chain,
                consistency_level="Strong",
                timeout=60,
            )
            log.info(f"Grep max-count recovery after={args!r} entry=query rows={list(query_rows)!r}")
            assert_results(query_rows, rows, one_line, FIELDS)


class TestMilvusClientGrepNgramAdmissionIndependent(GrepBase):
    """TC-L1-19. Validate explicit TEXT NGRAM creation and VARCHAR policy compatibility."""

    @pytest.mark.tags(CaseLabel.L1)
    @pytest.mark.parametrize("state", ["growing", "sealed"])
    @pytest.mark.parametrize("min_gram,max_gram", [(1, 1), (2, 3), (3, 4)], ids=["1-1", "2-3", "3-4"])
    def test_create_text_ngram(self, grep_client, request, state, min_gram, max_gram):
        client = grep_client
        name = f"grep_l1_19_text_{state}_{min_gram}_{max_gram}_{uuid4().hex[:12]}"
        request.addfinalizer(lambda: client.drop_collection(collection_name=name, timeout=60))
        schema = client.create_schema(auto_id=False, enable_dynamic_field=False)
        schema.add_field("id", DataType.INT64, is_primary=True)
        schema.add_field("vector", DataType.FLOAT_VECTOR, dim=4)
        schema.add_field("content", DataType.TEXT, nullable=True)
        client.create_collection(
            collection_name=name, schema=schema, shards_num=1, consistency_level="Strong", timeout=60
        )
        vector_indexes = client.prepare_index_params()
        vector_indexes.add_index(field_name="vector", index_type="FLAT", metric_type="L2")
        client.create_index(collection_name=name, index_params=vector_indexes, timeout=60)
        client.load_collection(collection_name=name, replica_number=1, timeout=60)
        rows = [
            {"id": 1, "content": "error timeout", "vector": [0.25, 0.5, 0.75, 1.0]},
            {"id": 2, "content": "header\n中文🙂 error", "vector": [0.25, 0.5, 0.75, 1.0]},
            {"id": 3, "content": "", "vector": [0.25, 0.5, 0.75, 1.0]},
            {"id": 4, "content": None, "vector": [0.25, 0.5, 0.75, 1.0]},
        ]
        inserted = client.insert(collection_name=name, data=rows, timeout=60)
        assert inserted["insert_count"] == len(rows)
        sealed_ids = set()
        if state == "sealed":
            client.flush(collection_name=name, timeout=60)
            sealed_ids = {row["id"] for row in rows}

        indexes = client.prepare_index_params()
        indexes.add_index(
            field_name="content",
            index_type="NGRAM",
            index_name="content_ngram",
            params={"min_gram": min_gram, "max_gram": max_gram},
        )
        assert client.list_indexes(collection_name=name, field_name="content", timeout=60) == []
        confirm_state(client, name, rows, sealed_ids, wait=True)
        client.create_index(collection_name=name, index_params=indexes, sync=False, timeout=60)
        info = client.describe_index(collection_name=name, index_name="content_ngram", timeout=60)
        after = sorted(visible_ids(client, name, expected_count=len(rows), ignore_growing=True))
        log.info(f"TEXT NGRAM create collection={name} state_before={state} sealed_ids_after={after} index={info}")
        assert info is not None and info["field_name"] == "content" and info["index_type"] == "NGRAM", info
        assert info["min_gram"] == str(min_gram) and info["max_gram"] == str(max_gram), info
        assert client.list_indexes(collection_name=name, field_name="content", timeout=60) == ["content_ngram"]

    @pytest.mark.tags(CaseLabel.L1)
    def test_text_ngram_rejects_invalid_parameters(self, grep_client, request):
        client = grep_client
        name = f"grep_l1_19_text_params_{uuid4().hex[:12]}"
        request.addfinalizer(lambda: client.drop_collection(collection_name=name, timeout=60))
        schema = client.create_schema(auto_id=False, enable_dynamic_field=False)
        schema.add_field("id", DataType.INT64, is_primary=True)
        schema.add_field("vector", DataType.FLOAT_VECTOR, dim=4)
        schema.add_field("content", DataType.TEXT)
        client.create_collection(
            collection_name=name, schema=schema, shards_num=1, consistency_level="Strong", timeout=60
        )
        inserted = client.insert(
            collection_name=name,
            data=[{"id": 1, "content": "中文🙂 error", "vector": [0.25, 0.5, 0.75, 1.0]}],
            timeout=60,
        )
        assert inserted["insert_count"] == 1

        explicit = "TEXT fields require an explicit NGRAM index"
        missing = "Ngram index must specify both min_gram and max_gram"
        invalid_range = "invalid min_gram or max_gram value for Ngram index"
        cases = [
            ("omitted_type", {"params": {"min_gram": 2, "max_gram": 3}}, 1100, explicit),
            ("empty_type", {"index_type": "", "params": {"min_gram": 2, "max_gram": 3}}, 1100, explicit),
            ("autoindex", {"index_type": "AUTOINDEX"}, 1100, explicit),
            ("inverted", {"index_type": "INVERTED"}, 1100, explicit),
            ("missing_both", {"index_type": "NGRAM"}, 1101, missing),
            ("missing_min", {"index_type": "NGRAM", "params": {"max_gram": 3}}, 1101, missing),
            ("missing_max", {"index_type": "NGRAM", "params": {"min_gram": 2}}, 1101, missing),
            (
                "fractional_min",
                {"index_type": "NGRAM", "params": {"min_gram": 1.5, "max_gram": 3}},
                1100,
                "min_gram for Ngram index must be an integer",
            ),
            (
                "nonnumeric_max",
                {"index_type": "NGRAM", "params": {"min_gram": 2, "max_gram": "abc"}},
                1100,
                "max_gram for Ngram index must be an integer",
            ),
            ("zero_min", {"index_type": "NGRAM", "params": {"min_gram": 0, "max_gram": 3}}, 1100, invalid_range),
            ("zero_max", {"index_type": "NGRAM", "params": {"min_gram": 2, "max_gram": 0}}, 1100, invalid_range),
            ("negative_min", {"index_type": "NGRAM", "params": {"min_gram": -1, "max_gram": 3}}, 1100, invalid_range),
            ("negative_max", {"index_type": "NGRAM", "params": {"min_gram": 2, "max_gram": -1}}, 1100, invalid_range),
            ("reversed", {"index_type": "NGRAM", "params": {"min_gram": 4, "max_gram": 3}}, 1100, invalid_range),
        ]
        for label, options, code, reason in cases:
            assert client.list_indexes(collection_name=name, field_name="content", timeout=60) == []
            indexes = client.prepare_index_params()
            indexes.add_index(field_name="content", index_name="content_ngram", **options)
            try:
                client.create_index(collection_name=name, index_params=indexes, sync=False, timeout=60)
            except MilvusException as error:
                log.info(
                    f"TEXT NGRAM rejected collection={name} case={label} params={options} code={error.code} {error.message}"
                )
                assert not isinstance(error, ParamError), error
                assert error.code == code and reason in error.message, error
                assert error.is_input_error and not error.retriable, error
            else:
                pytest.fail(f"TEXT index creation accepted {label}: {options!r}")
            assert client.list_indexes(collection_name=name, field_name="content", timeout=60) == []

            recovery = client.prepare_index_params()
            recovery.add_index(
                field_name="content",
                index_type="NGRAM",
                index_name="content_ngram",
                params={"min_gram": 2, "max_gram": 3},
            )
            client.create_index(collection_name=name, index_params=recovery, sync=False, timeout=60)
            info = client.describe_index(collection_name=name, index_name="content_ngram", timeout=60)
            log.info(f"TEXT NGRAM recovery collection={name} after={label} index={info}")
            assert info is not None and info["field_name"] == "content" and info["index_type"] == "NGRAM", info
            assert info["min_gram"] == "2" and info["max_gram"] == "3", info
            client.drop_index(collection_name=name, index_name="content_ngram", timeout=60)
        assert client.list_indexes(collection_name=name, field_name="content", timeout=60) == []

    @pytest.mark.tags(CaseLabel.L1)
    def test_create_varchar_ngram_and_autoindex(self, grep_client, request):
        client = grep_client
        name = f"grep_l1_19_varchar_{uuid4().hex[:12]}"
        request.addfinalizer(lambda: client.drop_collection(collection_name=name, timeout=60))
        schema = client.create_schema(auto_id=False, enable_dynamic_field=False)
        schema.add_field("id", DataType.INT64, is_primary=True)
        schema.add_field("vector", DataType.FLOAT_VECTOR, dim=4)
        schema.add_field("content", DataType.VARCHAR, max_length=256)
        client.create_collection(
            collection_name=name, schema=schema, shards_num=1, consistency_level="Strong", timeout=60
        )
        inserted = client.insert(
            collection_name=name,
            data=[{"id": 1, "content": "中文🙂 error", "vector": [0.25, 0.5, 0.75, 1.0]}],
            timeout=60,
        )
        assert inserted["insert_count"] == 1
        client.flush(collection_name=name, timeout=60)

        indexes = client.prepare_index_params()
        indexes.add_index(
            field_name="content",
            index_type="NGRAM",
            index_name="content_ngram",
            params={"min_gram": 2, "max_gram": 3},
        )
        client.create_index(collection_name=name, index_params=indexes, sync=False, timeout=60)
        info = client.describe_index(collection_name=name, index_name="content_ngram", timeout=60)
        log.info(f"VARCHAR NGRAM request collection={name} index={info}")
        assert info is not None and info["field_name"] == "content" and info["index_type"] == "NGRAM", info
        assert info["min_gram"] == "2" and info["max_gram"] == "3", info
        client.drop_index(collection_name=name, index_name="content_ngram", timeout=60)
        assert client.list_indexes(collection_name=name, field_name="content", timeout=60) == []

        indexes = client.prepare_index_params()
        indexes.add_index(field_name="content", index_type="AUTOINDEX", index_name="content_auto")
        client.create_index(collection_name=name, index_params=indexes, sync=False, timeout=60)
        info = client.describe_index(collection_name=name, index_name="content_auto", timeout=60)
        log.info(f"VARCHAR AUTOINDEX request collection={name} index={info}")
        assert info is not None and info["field_name"] == "content" and info["index_type"] == "AUTOINDEX", info
        assert client.list_indexes(collection_name=name, field_name="content", timeout=60) == ["content_auto"]


class TestMilvusClientGrepTextNgramSealedOnly(GrepNgramBase):
    """TC-L1-20. Compare loaded and reloaded TEXT NGRAM against the source and raw scan."""

    @pytest.mark.tags(CaseLabel.L1)
    @pytest.mark.parametrize("create_before_flush", [True, False], ids=["create-then-flush", "flush-then-create"])
    def test_text_ngram_load_and_reload(self, grep_client, request, create_before_flush):
        client = grep_client
        threshold = self._ngram_threshold(request)
        row_count = max(2048, threshold)
        prefix = f"grep_l1_20_{uuid4().hex[:12]}"
        raw_name = f"{prefix}_raw"
        indexed_name = f"{prefix}_ngram"
        multiline = "header\n中文🙂 error error\ntrailer"
        long_text = "header\n" + "x" * (70 * 1024) + "\n尾🙂 error"
        samples = [
            (301, "src/ready.py", "error ready"),
            (302, "src/main.py", multiline),
            (303, "src/copy.py", multiline),
            (304, "logs/long.log", long_text),
            (305, "logs/null.log", None),
            (306, "logs/empty.log", ""),
            (307, "logs/near.log", "erro rror"),
        ]
        samples.extend(
            (pk, "logs/filler.log", "ordinary filler") for pk in range(1000, 1000 + row_count - len(samples))
        )
        rows = [
            {"id": pk, "path": path, "content": content, "vector": [0.25, 0.5, 0.75, 1.0]}
            for pk, path, content in samples
        ]
        assert len(rows) == row_count
        expected = {
            301: [detail("error ready", 1, 0, [(0, 5)])],
            302: [detail("中文🙂 error error\n", 2, 7, [(11, 16), (17, 22)])],
            303: [detail("中文🙂 error error\n", 2, 7, [(11, 16), (17, 22)])],
            304: [detail("尾🙂 error", 3, 71688, [(8, 13)])],
        }
        schema = client.create_schema(auto_id=False, enable_dynamic_field=False)
        schema.add_field("id", DataType.INT64, is_primary=True)
        schema.add_field("vector", DataType.FLOAT_VECTOR, dim=4)
        schema.add_field("content", DataType.TEXT, nullable=True)
        schema.add_field("path", DataType.VARCHAR, max_length=256)
        vector_indexes = client.prepare_index_params()
        vector_indexes.add_index(field_name="vector", index_type="FLAT", metric_type="L2")
        text_indexes = client.prepare_index_params()
        text_indexes.add_index(
            field_name="content",
            index_type="NGRAM",
            index_name="content_ngram",
            params={"min_gram": 3, "max_gram": 3},
        )

        for name in (raw_name, indexed_name):
            register_collection_cleanup(request, client, name)
            client.create_collection(
                collection_name=name, schema=schema, shards_num=1, consistency_level="Strong", timeout=60
            )
            client.create_index(collection_name=name, index_params=vector_indexes, timeout=60)
            if name == indexed_name and create_before_flush:
                # Load the vector-only collection for ordinary queries that verify Growing visibility.
                client.load_collection(collection_name=name, replica_number=1, timeout=180)
            inserted = client.insert(collection_name=name, data=rows, timeout=60)
            assert inserted["insert_count"] == row_count

            if name == indexed_name and create_before_flush:
                visible = read_fixture_rows(client, name, expected_count=row_count, output_fields=["id"])
                assert len(visible) == row_count and {row["id"] for row in visible} == {row["id"] for row in rows}
                confirm_state(client, name, rows, sealed_ids=set())
                client.create_index(collection_name=name, index_params=text_indexes, sync=False, timeout=60)
                client.release_collection(collection_name=name, timeout=60)
                assert client.get_load_state(collection_name=name, timeout=60)["state"] == LoadState.NotLoad

            client.flush(collection_name=name, timeout=60)
            flushed = client.list_persistent_segments(
                collection_name=name, states=[ClientSegmentState.Flushed], timeout=60
            )
            flushed_sizes = {segment.segment_id: segment.num_rows for segment in flushed}
            assert sum(flushed_sizes.values()) == row_count, flushed_sizes
            log.info(f"TEXT NGRAM after Flush collection={name} segments={flushed_sizes}")
            if name == indexed_name and not create_before_flush:
                client.create_index(collection_name=name, index_params=text_indexes, sync=False, timeout=60)

        assert client.list_indexes(collection_name=raw_name, field_name="content", timeout=60) == []
        assert client.list_indexes(collection_name=indexed_name, field_name="content", timeout=60) == ["content_ngram"]
        deadline = time.monotonic() + 180
        while True:
            info = client.describe_index(collection_name=indexed_name, index_name="content_ngram", timeout=10)
            assert info is not None and info["field_name"] == "content" and info["index_type"] == "NGRAM", info
            assert (info["min_gram"], info["max_gram"]) == ("3", "3"), info
            assert info["state"] != "Failed", info
            if (
                info["state"] == "Finished"
                and info["total_rows"] == info["indexed_rows"] == row_count
                and info["pending_index_rows"] == 0
            ):
                break
            assert time.monotonic() < deadline, info
            time.sleep(1)
        log.info(f"TEXT NGRAM build finished collection={indexed_name} index={info}")

        fields = ["id", "path", "content"]
        results = {}
        for stage, name in (("scan", raw_name), ("indexed", indexed_name), ("reloaded", indexed_name)):
            if stage == "reloaded":
                client.release_collection(collection_name=name, timeout=60)
                deadline = time.monotonic() + 60
                while True:
                    load_state = client.get_load_state(collection_name=name, timeout=10)
                    if load_state["state"] == LoadState.NotLoad:
                        break
                    assert time.monotonic() < deadline, load_state
                    time.sleep(1)
                log.info(f"TEXT NGRAM collection released collection={name} state={load_state}")

            client.load_collection(collection_name=name, replica_number=1, timeout=180)
            load_state = client.get_load_state(collection_name=name, timeout=60)
            assert load_state["state"] == LoadState.Loaded, load_state
            loaded = client.list_loaded_segments(collection_name=name, timeout=60)
            sealed = {segment.segment_id: segment for segment in loaded if segment.state == SegmentState.Sealed}
            sealed_sizes = {segment_id: segment.num_rows for segment_id, segment in sealed.items()}
            assert sum(sealed_sizes.values()) == row_count, sealed_sizes
            if name == indexed_name:
                self._wait_for_content_ngram(client, indexed_name, row_count, threshold, raw_name=raw_name)
            collection_id = next(iter(sealed.values())).collection_id
            log.info(
                f"TEXT NGRAM collection loaded stage={stage} collection={name} collection_id={collection_id} "
                f"state={load_state} sealed_segments={sealed_sizes}"
            )

            actual = client.grep(
                collection_name=name,
                text_field="content",
                args="-F -e error",
                filter="",
                output_fields=fields,
                limit=100,
                offset=0,
                match_field="matches",
                consistency_level="Strong",
                timeout=60,
            )
            results[stage] = assert_results(actual, rows, expected, fields)
            hit_summary = {
                pk: {
                    "path": row["path"],
                    "content_bytes": len(row["content"].encode("utf-8")),
                    "matches": row["matches"],
                }
                for pk, row in results[stage].items()
            }
            log.info(f"TEXT NGRAM Grep result stage={stage} collection={name} hits={hit_summary}")

        assert results["indexed"] == results["scan"]
        assert results["reloaded"] == results["indexed"]


class TestMilvusClientGrepExternalIndependent(GrepBase):
    """When to add tests here: Grep on an isolated external source.

    Fixture: grep_client, one private Parquet object per scenario.
    """

    @pytest.mark.tags(CaseLabel.L1)
    @pytest.mark.parametrize("dtype", [DataType.VARCHAR, DataType.TEXT], ids=["varchar", "text"])
    def test_external_parquet_grep_and_reload(self, grep_client, request, dtype):
        """TC-L1-23.
        target: Grep mapped text, filters and returned fields after load and reload.
        method: Refresh a Parquet-backed collection once and run literal and line-start searches.
        expected: Exact source rows, virtual primary keys and UTF-8 match details.
        """
        import pyarrow as pa
        import pyarrow.parquet as pq
        from common.external_table_common import (
            build_external_source,
            build_external_spec,
            get_minio_config,
            new_minio_client,
            upload_parquet,
        )

        client = grep_client
        name = f"grep_l1_23_{dtype.name.lower()}_{uuid4().hex[:12]}"
        repeated = "header\nerror 中文🙂"
        documents = [
            ("doc-a", "demo", "src/a.py", "r1", repeated),
            ("doc-b", "demo", "src/b.py", "r2", repeated),
            ("doc-repo", "other", "src/c.py", "r3", "error outside repo"),
            ("doc-path", "demo", "docs/d.md", "r4", "error outside path"),
            ("doc-null", "demo", "src/null.py", "r5", None),
            ("doc-empty", "demo", "src/empty.py", "r6", ""),
            ("doc-inline", "demo", "src/inline.py", "r7", "中文🙂 error only"),
            ("doc-ok", "demo", "src/ok.py", "r8", "all good"),
        ]
        if dtype == DataType.TEXT:
            long_text = "header\n" + "x" * (70 * 1024) + "\nerror 尾🙂"
            documents.append(("doc-long", "demo", "src/long.log", "r9", long_text))
        source_by_doc = {
            key: {"doc_key": key, "repo": repo, "path": path, "revision": revision, "content": content}
            for key, repo, path, revision, content in documents
        }
        anchored = {
            "doc-a": [detail("error 中文🙂", 2, 7, [(0, 5)])],
            "doc-b": [detail("error 中文🙂", 2, 7, [(0, 5)])],
            "doc-repo": [detail("error outside repo", 1, 0, [(0, 5)])],
            "doc-path": [detail("error outside path", 1, 0, [(0, 5)])],
        }
        if dtype == DataType.TEXT:
            anchored["doc-long"] = [detail("error 尾🙂", 3, 71688, [(0, 5)])]
        literal = {**anchored, "doc-inline": [detail("中文🙂 error only", 1, 0, [(11, 16)])]}
        matches_filter = {"doc-a", "doc-b", "doc-inline", "doc-long"}
        repo_path_filter = 'repo == "demo" and path like "src/%"'
        cases = [
            ("literal_all", "-F -e error", "", literal),
            (
                "literal_filtered",
                "-F -e error",
                repo_path_filter,
                {key: hits for key, hits in literal.items() if key in matches_filter},
            ),
            ("line_start_all", '-e "^error"', "", anchored),
            (
                "line_start_filtered",
                '-e "^error"',
                repo_path_filter,
                {key: hits for key, hits in anchored.items() if key in matches_filter},
            ),
        ]

        table = pa.table(
            {
                "src_key": pa.array([doc[0] for doc in documents], type=pa.string()),
                "src_repo": pa.array([doc[1] for doc in documents], type=pa.string()),
                "src_path": pa.array([doc[2] for doc in documents], type=pa.string()),
                "src_revision": pa.array([doc[3] for doc in documents], type=pa.string()),
                "src_text": pa.array([doc[4] for doc in documents], type=pa.string()),
                "src_embedding": pa.array([[0.25, 0.5, 0.75, 1.0]] * len(documents), type=pa.list_(pa.float32(), 4)),
            }
        )
        parquet = io.BytesIO()
        pq.write_table(table, parquet, compression="snappy")
        parquet_bytes = parquet.getvalue()
        cfg = get_minio_config(
            minio_host=request.config.getoption("--minio_host"),
            minio_bucket=request.config.getoption("--minio_bucket"),
        )
        cfg["access_key"] = os.getenv("MILVUS_EXTERNAL_SOURCE_MINIO_ACCESS_KEY", cfg["access_key"])
        cfg["secret_key"] = os.getenv("MILVUS_EXTERNAL_SOURCE_MINIO_SECRET_KEY", cfg["secret_key"])
        minio = new_minio_client(cfg)
        prefix = f"grep-e2e/{name}"
        key = f"{prefix}/data.parquet"
        request.addfinalizer(lambda: minio.remove_object(cfg["bucket"], key))
        upload_parquet(minio, cfg["bucket"], key, parquet_bytes)
        log.info(
            f"External Grep source collection={name} object={key} rows={len(documents)} "
            f"bytes={len(parquet_bytes)} sha256={hashlib.sha256(parquet_bytes).hexdigest()}"
        )

        schema = client.create_schema(
            auto_id=False,
            enable_dynamic_field=False,
            external_source=build_external_source(cfg, prefix),
            external_spec=build_external_spec(cfg, fmt="parquet"),
        )
        schema.add_field("doc_key", DataType.VARCHAR, max_length=64, external_field="src_key")
        schema.add_field("repo", DataType.VARCHAR, max_length=64, external_field="src_repo")
        schema.add_field("path", DataType.VARCHAR, max_length=256, external_field="src_path")
        schema.add_field("revision", DataType.VARCHAR, max_length=64, external_field="src_revision")
        if dtype == DataType.VARCHAR:
            schema.add_field("content", DataType.VARCHAR, max_length=512, nullable=True, external_field="src_text")
        else:
            schema.add_field("content", DataType.TEXT, nullable=True, external_field="src_text")
        schema.add_field("embedding", DataType.FLOAT_VECTOR, dim=4, external_field="src_embedding")
        # Pytest runs finalizers in reverse order, so the external collection is dropped before the Parquet file.
        register_collection_cleanup(request, client, name)
        client.create_collection(
            collection_name=name, schema=schema, shards_num=1, consistency_level="Strong", timeout=60
        )
        job_id = client.refresh_external_collection(collection_name=name, timeout=60)
        deadline = time.monotonic() + 180
        while True:
            refresh = client.get_refresh_external_collection_progress(job_id=job_id, timeout=10)
            assert refresh.state != "RefreshFailed", (job_id, refresh.reason)
            if refresh.state == "RefreshCompleted":
                break
            assert time.monotonic() < deadline, (job_id, refresh.state, refresh.progress)
            time.sleep(1)
        log.info(f"External Grep refreshed collection={name} job={job_id} state={refresh.state}")
        indexes = client.prepare_index_params()
        indexes.add_index(field_name="embedding", index_type="FLAT", metric_type="L2")
        client.create_index(collection_name=name, index_params=indexes, timeout=120)

        fields = ["__virtual_pk__", "doc_key", "repo", "path", "revision", "content"]
        initial_primary_keys = None
        for stage in ("loaded", "reloaded"):
            if stage == "reloaded":
                client.release_collection(collection_name=name, timeout=60)
                deadline = time.monotonic() + 60
                while True:
                    load = client.get_load_state(collection_name=name, timeout=10)
                    if load["state"] == LoadState.NotLoad:
                        break
                    assert time.monotonic() < deadline, load
                    time.sleep(1)
            client.load_collection(collection_name=name, replica_number=1, timeout=120)
            assert client.get_load_state(collection_name=name, timeout=60)["state"] == LoadState.Loaded
            ordinary = client.query(
                collection_name=name, filter="", output_fields=fields, limit=100, consistency_level="Strong", timeout=60
            )
            primary_keys = {row["doc_key"]: row["__virtual_pk__"] for row in ordinary}
            assert len(ordinary) == len(primary_keys) == len(set(primary_keys.values())) == len(documents)
            assert set(primary_keys) == set(source_by_doc)
            assert all(type(pk) is int for pk in primary_keys.values())
            for row in ordinary:
                reference = {"__virtual_pk__": primary_keys[row["doc_key"]], **source_by_doc[row["doc_key"]]}
                assert dict(row) == reference
            if stage == "loaded":
                initial_primary_keys = primary_keys
            else:
                assert primary_keys == initial_primary_keys
            log.info(f"External Grep baseline collection={name} stage={stage} primary_keys={primary_keys}")

            for label, args, filter_expr, expected in cases:
                result = client.grep(
                    collection_name=name,
                    text_field="content",
                    args=args,
                    filter=filter_expr,
                    output_fields=fields,
                    limit=100,
                    offset=0,
                    match_field="matches",
                    consistency_level="Strong",
                    timeout=60,
                )
                actual = {row["doc_key"]: dict(row) for row in result}
                assert len(result) == len(actual)
                assert set(actual) == set(expected), (dtype, stage, label, set(actual), set(expected))
                for doc_key, matches in expected.items():
                    reference = {
                        "__virtual_pk__": primary_keys[doc_key],
                        **source_by_doc[doc_key],
                        "matches": {"items": matches},
                    }
                    assert actual[doc_key] == reference, (stage, label, doc_key)
                evidence = {
                    doc_key: {
                        "pk": row["__virtual_pk__"],
                        "path": row["path"],
                        "content_bytes": len(row["content"].encode("utf-8")),
                        "matches": row["matches"],
                    }
                    for doc_key, row in actual.items()
                }
                log.info(f"External Grep result collection={name} stage={stage} case={label} hits={evidence}")


class TestMilvusClientGrepRepeatedIndependent(GrepBase):
    """When to add tests here: bounded sequential/concurrent request independence.

    Fixture: grep_client, isolated static collections; no general mixed workload.
    """

    @pytest.mark.tags(CaseLabel.L2)
    @pytest.mark.asyncio
    @pytest.mark.parametrize("string_pk", [False, True], ids=["int64-pk", "varchar-pk"])
    async def test_repeated_queries_and_sdk_decoding(self, grep_client, request, string_pk):
        """TC-L2-01.
        target: Old response objects survive later requests and collection reload.
        method: Two PK types, complex projections and representative sync/async decoding.
        expected: Source rows and every detail remain unchanged and independently correct.
        """
        client = grep_client
        name = f"grep_repeated_{uuid4().hex[:12]}"
        fields = FIELDS + ["meta", "tags", "score", "vector"]
        rows = [{field: row[field] for field in fields} for row in projected_rows()]
        rows[1]["content"] = "中文 error error"
        for pk in range(400, 416):
            rows.append(
                {
                    **source_row(pk, "ordinary filler"),
                    "meta": {"text": "filler", "pk": pk},
                    "tags": ["filler", str(pk)],
                    "score": pk,
                    "vector": [pk + 0.25, pk + 0.5, pk + 0.75, pk + 1.0],
                }
            )
        if string_pk:
            for row in rows:
                row["id"] = str(row["id"])
        # Keep the three matching rows in distinct write batches.
        random.Random(77).shuffle(rows)
        first_batch, second_batch, third_batch = rows[:6], rows[6:12], rows[12:]

        def cleanup():
            if client.has_collection(collection_name=name, timeout=60):
                client.drop_collection(collection_name=name, timeout=60)

        request.addfinalizer(cleanup)
        schema = client.create_schema(auto_id=False, enable_dynamic_field=False)
        if string_pk:
            schema.add_field("id", DataType.VARCHAR, is_primary=True, max_length=64)
        else:
            schema.add_field("id", DataType.INT64, is_primary=True)
        schema.add_field("content", DataType.VARCHAR, max_length=65535, nullable=True)
        for field in ("repo", "path", "revision"):
            schema.add_field(field, DataType.VARCHAR, max_length=256)
        schema.add_field("meta", DataType.JSON)
        schema.add_field("tags", DataType.ARRAY, element_type=DataType.VARCHAR, max_capacity=8, max_length=64)
        schema.add_field("score", DataType.INT64, nullable=True)
        schema.add_field("vector", DataType.FLOAT_VECTOR, dim=4)
        indexes = client.prepare_index_params()
        indexes.add_index(field_name="vector", index_type="FLAT", metric_type="L2")
        client.create_collection(
            collection_name=name, schema=schema, shards_num=1, consistency_level="Strong", timeout=60
        )
        client.create_index(collection_name=name, index_params=indexes, timeout=60)
        client.load_collection(collection_name=name, replica_number=1, timeout=120)
        client.insert(collection_name=name, data=first_batch, timeout=60)
        client.flush(collection_name=name, timeout=60)
        client.insert(collection_name=name, data=second_batch, timeout=60)
        client.flush(collection_name=name, timeout=60)
        client.insert(collection_name=name, data=third_batch, timeout=60)

        ordinary = client.query(
            collection_name=name,
            filter="",
            output_fields=fields,
            limit=100,
            offset=0,
            consistency_level="Strong",
            timeout=60,
        )
        assert_results(ordinary, rows, {row["id"]: [] for row in rows}, fields, match_field=None)
        patterns = ("error", "info", "__GREP_NO_MATCH__")
        expected_by_pattern = {pattern: expected_literal(rows, pattern) for pattern in patterns}
        expected_error = expected_by_pattern["error"]

        grep_raw = client.grep(
            collection_name=name,
            text_field="content",
            args="-F -e error",
            filter="",
            output_fields=fields,
            limit=100,
            offset=0,
            consistency_level="Strong",
            timeout=60,
        )
        grep_snapshot = deepcopy(assert_results(grep_raw, rows, expected_error, fields))
        # Leave this response unread until reload. Even logging it can decode and cache the rows.
        unread_response = client.grep(
            collection_name=name,
            text_field="content",
            args="-F -e error",
            filter="",
            output_fields=fields,
            limit=100,
            offset=0,
            consistency_level="Strong",
            timeout=60,
        )

        def assert_retained(checkpoint):
            assert assert_results(grep_raw, rows, expected_error, fields) == grep_snapshot, checkpoint
            log.info(f"Repeated Grep original response verified collection={name} checkpoint={checkpoint}")

        log.info(f"Repeated Grep initial collection={name} rows={grep_snapshot}")
        for round_number in range(1, 7):
            if round_number % 2:
                projection = fields[::-1]
                match_field = "text_hits"
            else:
                projection = ["id", "tags", "content", "meta"]
                match_field = "matches"
            for pattern in patterns:
                result = client.grep(
                    collection_name=name,
                    text_field="content",
                    args=f"-F -e {pattern}",
                    filter="",
                    output_fields=projection,
                    limit=100,
                    offset=0,
                    match_field=match_field,
                    consistency_level="Strong",
                    timeout=60,
                )
                actual = assert_results(result, rows, expected_by_pattern[pattern], projection, match_field=match_field)
                log.info(f"Repeated Grep round={round_number} pattern={pattern} field={match_field} rows={actual}")
                assert_retained(f"round {round_number}, {pattern}")
            page = client.grep(
                collection_name=name,
                text_field="content",
                args="-F -e error",
                filter="",
                output_fields=fields,
                limit=1,
                offset=1,
                match_field="matches",
                consistency_level="Strong",
                timeout=60,
            )
            actual = assert_results(page, rows, expected_error, fields, limit=1, offset=1)
            log.info(f"Repeated Grep round={round_number} limit=1 offset=1 rows={actual}")
            assert_retained(f"round {round_number}, page")

        client.release_collection(collection_name=name, timeout=60)
        deadline = time.monotonic() + 60
        while True:
            load_state = client.get_load_state(collection_name=name, timeout=10)
            if load_state["state"] == LoadState.NotLoad:
                break
            assert time.monotonic() < deadline, load_state
            time.sleep(0.5)
        assert_retained("after release")
        client.load_collection(collection_name=name, replica_number=1, timeout=120)
        assert client.get_load_state(collection_name=name, timeout=60)["state"] == LoadState.Loaded
        assert_retained("after reload, before fresh Grep")
        assert assert_results(unread_response, rows, expected_error, fields) == grep_snapshot
        fresh = client.grep(
            collection_name=name,
            text_field="content",
            args="-F -e error",
            filter="",
            output_fields=fields,
            limit=100,
            offset=0,
            match_field="matches",
            consistency_level="Strong",
            timeout=60,
        )
        actual = assert_results(fresh, rows, expected_error, fields)
        assert actual == grep_snapshot
        log.info(f"Repeated Grep fresh after reload collection={name} rows={actual}")
        assert_retained("after fresh Grep")

        self.init_async_milvus_client()
        async_client = self.async_milvus_client_wrap.async_milvus_client
        try:
            for match_field in ("matches", "text_hits"):
                result = await async_client.grep(
                    collection_name=name,
                    text_field="content",
                    args="-F -e error",
                    filter="",
                    output_fields=fields,
                    limit=100,
                    offset=0,
                    match_field=match_field,
                    consistency_level="Strong",
                    timeout=60,
                )
                actual = assert_results(result, rows, expected_error, fields, match_field=match_field)
                log.info(f"Repeated Grep async collection={name} field={match_field} rows={actual}")
        finally:
            await async_client.close()

    @pytest.mark.tags(CaseLabel.L2)
    @pytest.mark.parametrize("workers", [4, 8])
    def test_concurrent_grep_independent_results(self, grep_client, request, workers):
        """TC-L2-14. Verify four different Grep requests over 20 concurrent rounds."""
        name = f"grep_l2_14_{workers}_{uuid4().hex[:12]}"
        fields = ["id", "content", "repo", "path", "revision"]
        rows = [
            source_row(101, "error alpha", repo="demo-a"),
            source_row(102, "info\nERROR beta", repo="demo-a"),
            source_row(201, "warning gamma", repo="demo-b"),
            source_row(202, "info\nerror delta", repo="demo-b"),
            source_row(301, "info only", repo="demo-a"),
        ]
        schema = grep_client.create_schema(auto_id=False, enable_dynamic_field=False)
        schema.add_field("id", DataType.INT64, is_primary=True)
        schema.add_field("vector", DataType.FLOAT_VECTOR, dim=4)
        schema.add_field("content", DataType.VARCHAR, max_length=65535)
        for field in ("repo", "path", "revision"):
            schema.add_field(field, DataType.VARCHAR, max_length=256)
        indexes = grep_client.prepare_index_params()
        indexes.add_index(field_name="vector", index_type="FLAT", metric_type="L2")

        def cleanup():
            if grep_client.has_collection(collection_name=name, timeout=60):
                grep_client.drop_collection(collection_name=name, timeout=60)

        request.addfinalizer(cleanup)
        grep_client.create_collection(
            collection_name=name,
            schema=schema,
            shards_num=1,
            consistency_level="Strong",
            timeout=60,
        )
        inserted = grep_client.insert(collection_name=name, data=rows, timeout=60)
        assert inserted["insert_count"] == len(rows)
        grep_client.flush(collection_name=name, timeout=60)
        grep_client.create_index(collection_name=name, index_params=indexes, timeout=120)
        grep_client.load_collection(collection_name=name, replica_number=1, timeout=120)
        assert grep_client.get_load_state(collection_name=name, timeout=60)["state"] == LoadState.Loaded

        hits = {
            101: [detail("error alpha", 1, 0, [(0, 5)])],
            102: [detail("ERROR beta", 2, 5, [(0, 5)])],
            201: [detail("warning gamma", 1, 0, [(0, 7)])],
            202: [detail("error delta", 2, 5, [(0, 5)])],
        }
        groups = [
            ("A", 'repo == "demo-a"', "-F -e error", {101: hits[101]}),
            ("B", 'repo == "demo-b"', "-F -e warning", {201: hits[201]}),
            ("C", "", "-i -F -e error", {pk: hits[pk] for pk in (101, 102, 202)}),
            ("D", "", "-F -e __GREP_NO_MATCH__", {}),
        ]

        def serial_check(phase):
            for group, expr, args, expected in groups:
                result = grep_client.grep(
                    collection_name=name,
                    text_field="content",
                    args=args,
                    filter=expr,
                    output_fields=fields,
                    limit=100,
                    offset=0,
                    match_field="matches",
                    consistency_level="Strong",
                    timeout=60,
                )
                actual = assert_results(result, rows, expected, fields)
                log.info(f"Grep serial phase={phase} workers={workers} group={group} rows={actual}")

        serial_check("before")
        clients = []
        observations = []
        barrier = threading.Barrier(workers, timeout=90)
        request_errors = SimpleQueue()
        try:
            for _ in range(workers):
                clients.append(new_client())

            def worker(index):
                client = clients[index]
                responses = []
                for round_number in range(20):
                    group, expr, args, expected = groups[(index + round_number) % len(groups)]
                    try:
                        barrier.wait()
                        start = time.monotonic()
                        result = client.grep(
                            collection_name=name,
                            text_field="content",
                            args=args,
                            filter=expr,
                            output_fields=fields,
                            limit=100,
                            offset=0,
                            match_field="matches",
                            consistency_level="Strong",
                            timeout=60,
                        )
                        end = time.monotonic()
                        actual = assert_results(result, rows, expected, fields)
                        responses.append(
                            {
                                "worker": index,
                                "round": round_number,
                                "group": group,
                                "args": args,
                                "filter": expr,
                                "start": start,
                                "end": end,
                                "rows": list(actual.values()),
                            }
                        )
                    except Exception as error:
                        error.add_note(f"TC-L2-14 worker={index} round={round_number} group={group}")
                        if not isinstance(error, threading.BrokenBarrierError):
                            request_errors.put(error)
                        barrier.abort()
                        raise
                return responses

            with ThreadPoolExecutor(max_workers=workers) as pool:
                futures = [pool.submit(worker, index) for index in range(workers)]
            # All workers have exited. Report the request failure that broke the barrier first.
            if not request_errors.empty():
                raise request_errors.get()
            for future in futures:
                observations.extend(future.result())
        finally:
            for client in clients:
                client.close()
        assert len(observations) == workers * 20
        for observation in observations:
            log.info(f"Grep concurrent request workers={workers} {json.dumps(observation)}")
        overlapping_groups = {
            a["group"]
            for a in observations
            if any(
                a["round"] == b["round"]
                and a["group"] != b["group"]
                and a["start"] < b["end"]
                and b["start"] < a["end"]
                for b in observations
            )
        }
        assert overlapping_groups == {"A", "B", "C", "D"}, overlapping_groups
        log.info(f"Grep concurrent overlap workers={workers} groups={sorted(overlapping_groups)}")
        serial_check("after")


class TestMilvusClientGrepDuplicatesSealedAndGrowing(GrepNgramBase):
    """Check duplicate source text under distinct primary keys across collection states."""

    @pytest.mark.tags(CaseLabel.L2)
    @pytest.mark.parametrize("dtype", [DataType.VARCHAR, DataType.TEXT], ids=["VARCHAR", "TEXT"])
    def test_duplicate_text_and_sparse_filters(self, grep_client, request, dtype):
        """TC-L2-06. Compare Growing and two-partition Sealed results with unique row identities."""
        client = grep_client
        threshold = self._ngram_threshold(request)
        rows_per_partition = max(2048, threshold)
        prefix = f"grep_l2_06_{dtype.name.lower()}_{uuid4().hex[:12]}"
        left_start = 10000
        right_start = left_start + rows_per_partition
        late_left = right_start - 1
        late_right = right_start + rows_per_partition - 1
        samples = {
            "left": [
                source_row(101, "error", path="src/a.py"),
                source_row(309, "error", repo="other", path="src/c.py"),
                source_row(511, "info only", path="src/e.py"),
                source_row(601, "prefix\nerror", repo="controls"),
            ],
            "right": [
                source_row(205, "error", path="src/b.py"),
                source_row(410, "error", path="docs/readme.md"),
                source_row(602, "中文 error error", repo="controls"),
            ],
        }
        matched = {pk: [detail("error", 1, 0, [(0, 5)])] for pk in (101, 205, 309, 410, late_left, late_right)}
        matched[601] = [detail("error", 2, 7, [(0, 5)])]
        matched[602] = [detail("中文 error error", 1, 0, [(7, 12), (13, 18)])]
        cases = (
            ("all", "", 100, 0, set(matched)),
            ("duplicates", "id < 600", 100, 0, {101, 205, 309, 410}),
            ("repo_path", 'repo == "demo" and path like "src/%"', 100, 0, {101, 205}),
            ("ids", "id in [101,309,511]", 100, 0, {101, 309}),
            ("range", "id >= 200 and id < 400", 100, 0, {205, 309}),
            ("page", "", 2, 1, set(matched)),
        )

        schema = client.create_schema(auto_id=False, enable_dynamic_field=False)
        schema.add_field("id", DataType.INT64, is_primary=True)
        schema.add_field("vector", DataType.FLOAT_VECTOR, dim=4)
        if dtype == DataType.VARCHAR:
            schema.add_field("content", DataType.VARCHAR, max_length=65535)
        else:
            schema.add_field("content", DataType.TEXT)
        for field in ("repo", "path", "revision"):
            schema.add_field(field, DataType.VARCHAR, max_length=256)
        vector_index = client.prepare_index_params()
        vector_index.add_index(field_name="vector", index_type="FLAT", metric_type="L2")

        results_by_state = {}
        for state in ("growing", "sealed", "sealed_ngram"):
            name = f"{prefix}_{state}"
            register_collection_cleanup(request, client, name)
            client.create_collection(
                collection_name=name,
                schema=schema,
                shards_num=1,
                consistency_level="Strong",
                timeout=60,
            )
            for partition in samples:
                client.create_partition(collection_name=name, partition_name=partition, timeout=60)
            client.create_index(collection_name=name, index_params=vector_index, timeout=180)
            if state == "growing":
                client.load_collection(collection_name=name, replica_number=1, timeout=180)

            rows = []
            for partition, filler_start, late_pk in (
                ("left", left_start, late_left),
                ("right", right_start, late_right),
            ):
                fixed_rows = samples[partition]
                # Reserve one filler slot for the same late hit in every state of this partition.
                slots = 250 if state == "growing" else rows_per_partition - len(fixed_rows)
                middle = fixed_rows[1:] + [
                    source_row(pk, "ordinary text") for pk in range(filler_start, filler_start + slots - 1)
                ]
                random.Random(20261111).shuffle(middle)
                batch = [fixed_rows[0], *middle, source_row(late_pk, "error", repo="controls")]
                inserted = client.insert(collection_name=name, partition_name=partition, data=batch, timeout=60)
                assert inserted["insert_count"] == len(batch)
                rows.extend(batch)
            row_count = 507 if state == "growing" else 2 * rows_per_partition
            assert len(rows) == len({row["id"] for row in rows}) == row_count

            info = None
            if state != "growing":
                client.flush(collection_name=name, timeout=60)
                if state == "sealed_ngram":
                    ngram = client.prepare_index_params()
                    ngram.add_index(
                        field_name="content",
                        index_type="NGRAM",
                        index_name="content_ngram",
                        params={"min_gram": 3, "max_gram": 3},
                    )
                    client.create_index(collection_name=name, index_params=ngram, sync=True, timeout=180)
                client.load_collection(collection_name=name, replica_number=1, timeout=180)

            load_state = client.get_load_state(collection_name=name, timeout=60)
            assert load_state["state"] == LoadState.Loaded, load_state
            content_indexes = client.list_indexes(collection_name=name, field_name="content", timeout=60)
            assert content_indexes == (["content_ngram"] if state == "sealed_ngram" else []), content_indexes
            if state == "growing":
                # All fixture IDs are positive. A nonempty filter lets Grep return every row without a page limit.
                visible = client.grep(
                    collection_name=name,
                    text_field="content",
                    args='-e "^."',
                    filter="id >= 0",
                    output_fields=["id"],
                    limit=None,
                    offset=0,
                    match_field="matches",
                    consistency_level="Strong",
                    timeout=60,
                )
                assert len(visible) == row_count and {row["id"] for row in visible} == {row["id"] for row in rows}
                sealed = [
                    segment.segment_id
                    for segment in client.list_loaded_segments(collection_name=name, timeout=60)
                    if segment.state == SegmentState.Sealed
                ]
                flushed = client.list_persistent_segments(
                    collection_name=name,
                    states=[ClientSegmentState.Flushed],
                    timeout=60,
                )
                if sealed or flushed:
                    pytest.skip(
                        f"BLOCKED: Growing data already sealed collection={name} sealed={sealed} flushed={flushed}"
                    )
                log.info(f"Grep duplicate text ready collection={name} state={state} visible=507 sealed=0")
            else:
                deadline = time.monotonic() + 60
                while True:
                    sealed = {
                        segment.segment_id: segment
                        for segment in client.list_loaded_segments(collection_name=name, timeout=60)
                        if segment.state == SegmentState.Sealed
                    }
                    flushed = {
                        segment.segment_id
                        for segment in client.list_persistent_segments(
                            collection_name=name,
                            states=[ClientSegmentState.Flushed],
                            timeout=60,
                        )
                    }
                    layout = {sid: (s.partition_id, s.num_rows) for sid, s in sealed.items()}
                    partition_rows = {}
                    for partition_id, num_rows in layout.values():
                        partition_rows[partition_id] = partition_rows.get(partition_id, 0) + num_rows
                    if set(sealed) <= flushed and sorted(partition_rows.values()) == [
                        rows_per_partition,
                        rows_per_partition,
                    ]:
                        break
                    if time.monotonic() >= deadline:
                        pytest.fail(
                            f"Timed out waiting for {rows_per_partition} loaded Sealed rows in each of left and right "
                            f"collection={name} state={state} partition_rows={partition_rows} "
                            f"sealed_segments={layout} flushed_segments={sorted(flushed)}"
                        )
                    time.sleep(1)
                if state == "sealed_ngram":
                    info = self._wait_for_content_ngram(client, name, row_count, threshold)
                    assert info["min_gram"] == info["max_gram"] == "3", info
                collection_id = next(iter(sealed.values())).collection_id
                log.info(
                    f"Grep duplicate text ready collection={name} state={state} collection_id={collection_id} "
                    f"sealed_segments={layout} index={info}"
                )

            results_by_state[state] = {}
            for label, filter_expr, limit, offset, ids in cases:
                expected = {pk: matched[pk] for pk in ids}
                actual = client.grep(
                    collection_name=name,
                    text_field="content",
                    args="-F -e error",
                    filter=filter_expr,
                    output_fields=FIELDS,
                    limit=limit,
                    offset=offset,
                    match_field="matches",
                    consistency_level="Strong",
                    timeout=60,
                )
                by_pk = assert_results(actual, rows, expected, FIELDS, limit=limit, offset=offset)
                log.info(
                    f"Grep duplicate text result collection={name} state={state} case={label} "
                    f"filter={filter_expr!r} limit={limit} offset={offset} rows={by_pk!r}"
                )
                results_by_state[state][label] = by_pk
        assert results_by_state["growing"] == results_by_state["sealed"] == results_by_state["sealed_ngram"]


def _grep_proto(arguments, *, field="text", output="matches", export=True, use_inverted_index=None):
    proto = _grep_chain(arguments=arguments, output=output, export=export, field=field).to_proto()
    if use_inverted_index is not None:
        if isinstance(use_inverted_index, bool):
            proto.ops[0].params["use_inverted_index"].bool_value = use_inverted_index
        elif isinstance(use_inverted_index, str):
            proto.ops[0].params["use_inverted_index"].string_value = use_inverted_index
        else:
            proto.ops[0].params["use_inverted_index"].int64_value = use_inverted_index
    return proto


def _decode_grep_rows(response):
    if not response.fields_data:
        return []
    columns = {}
    num_rows = None
    for field in response.fields_data:
        scalars = field.scalars
        kind = scalars.WhichOneof("data")
        if kind == "long_data":
            values = list(scalars.long_data.data)
        elif kind == "string_data":
            values = list(scalars.string_data.data)
        elif kind == "json_data":
            values = [json.loads(raw.decode("utf-8")) if raw else None for raw in scalars.json_data.data]
        else:
            raise AssertionError(f"Unexpected scalar field type {kind!r} for {field.field_name!r}")
        if field.valid_data:
            values = [val if valid else None for val, valid in zip(values, field.valid_data)]
        columns[field.field_name] = values
        num_rows = len(values) if num_rows is None else num_rows
    return [{name: values[i] for name, values in columns.items()} for i in range(num_rows or 0)]


def _query_grep_proto(
    client,
    collection_name,
    *,
    arguments,
    field="text",
    output="matches",
    export=True,
    use_inverted_index=None,
    expr="revision >= 0",
    output_fields=None,
    limit=100,
):
    proto = _grep_proto(
        arguments,
        field=field,
        output=output,
        export=export,
        use_inverted_index=use_inverted_index,
    )
    fields = ["id", "revision", "text"] if output_fields is None else output_fields
    request = Prepare.query_request(
        collection_name,
        expr,
        fields,
        [],
        limit=limit,
        consistency_level="Strong",
    )
    request.function_chains.append(proto)
    response = client._get_connection()._stub.Query(request, timeout=TIMEOUT)
    check_status(response.status)
    return _decode_grep_rows(response)


class TestMilvusClientGrepInvertedIndex(TestMilvusClientV2Base):
    def _create_collection(self, client, text_type=DataType.TEXT, *, enable_match=True):
        name = cf.gen_unique_str("grep_inv_idx")
        schema = client.create_schema(auto_id=False, enable_dynamic_field=False)
        schema.add_field("id", DataType.INT64, is_primary=True)
        text_kwargs = {"nullable": True}
        if text_type == DataType.VARCHAR:
            text_kwargs["max_length"] = 65535
        if enable_match:
            text_kwargs["enable_analyzer"] = True
            text_kwargs["enable_match"] = True
        schema.add_field("text", text_type, **text_kwargs)
        schema.add_field("revision", DataType.INT64)
        schema.add_field("metadata", DataType.JSON)
        schema.add_field("vector", DataType.FLOAT_VECTOR, dim=2)
        index = client.prepare_index_params()
        index.add_index(field_name="vector", index_type="FLAT", metric_type="L2")
        self.create_collection(client, name, schema=schema, index_params=index, consistency_level="Strong")
        return name

    @staticmethod
    def _row(pk, text, revision=None):
        rev = pk if revision is None else revision
        return {
            "id": pk,
            "text": text,
            "revision": rev,
            "metadata": {"body": text or ""},
            "vector": [float(rev), 1.0],
        }

    @pytest.mark.tags(CaseLabel.L1)
    @pytest.mark.parametrize("text_type", [DataType.VARCHAR, DataType.TEXT])
    def test_grep_inverted_index_validation(self, text_type):
        """Reject use_inverted_index=True on fields without enable_match, JSON fields, or non-bool values."""
        client = self._client()
        no_match = self._create_collection(client, text_type, enable_match=False)
        with_match = self._create_collection(client, text_type, enable_match=True)
        self.insert(client, no_match, [self._row(1, "foo")])
        self.insert(client, with_match, [self._row(1, "foo")])

        with pytest.raises(MilvusException, match="enable_match") as exc:
            _query_grep_proto(client, no_match, arguments="-e foo", use_inverted_index=True)
        assert exc.value.code == 1100

        for json_field in ["metadata", 'metadata["body"]']:
            with pytest.raises(MilvusException, match="VarChar or Text") as exc:
                _query_grep_proto(client, with_match, arguments="-e foo", field=json_field, use_inverted_index=True)
            assert exc.value.code == 1100

        for bad_val in ["true", 1]:
            with pytest.raises(MilvusException, match="must be a bool") as exc:
                _query_grep_proto(client, with_match, arguments="-e foo", use_inverted_index=bad_val)
            assert exc.value.code == 1100

        rows = _query_grep_proto(client, no_match, arguments="-e foo", use_inverted_index=False)
        assert [r["id"] for r in rows] == [1]
        json_rows = _query_grep_proto(
            client,
            with_match,
            arguments="-e foo",
            field='metadata["body"]',
            use_inverted_index=False,
        )
        assert [r["id"] for r in json_rows] == [1]

    @pytest.mark.tags(CaseLabel.L1)
    @pytest.mark.parametrize("text_type", [DataType.VARCHAR, DataType.TEXT])
    def test_grep_inverted_index_semantics_and_modes(self, text_type):
        """Verify token-level filtering, boolean/punctuation trees, no VARCHAR probe, and grep output modes."""
        client = self._client()
        name = self._create_collection(client, text_type, enable_match=True)
        texts = [
            "foobar",                  # 0: substring match only (not a token "foo")
            "foo",                     # 1
            "foo bar",                 # 2
            "foo middle bar",          # 3
            "bar",                     # 4
            "foo :: bar",              # 5: phrase false positive for "foo bar", exact match for "foo.*::.*bar"
            "::",                      # 6
            "FOO upper",               # 7
            "line0\nfoo\nfoo\nline3",  # 8: multi-line for -c / -q / -m / -A / -B
            None,                      # 9
            "",                        # 10
            "ordinary",                # 11
        ]
        self.insert(client, name, [self._row(i, t) for i, t in enumerate(texts)])
        self.flush(client, name)
        self.release_collection(client, name)
        self.load_collection(client, name)

        # Row 0 is "foobar": with limit=1 and use_inverted_index=True, VARCHAR must NOT probe row 0.
        limited = _query_grep_proto(client, name, arguments="-e foo", use_inverted_index=True, limit=1)
        assert [r["id"] for r in limited] == [1]

        cases = [
            ("-e foo", [1, 2, 3, 5, 8], [0, 1, 2, 3, 5, 8]),
            ('-F -e "foo bar"', [2], [2]),
            ('-e "foo.*bar"', [2, 3, 5], [0, 2, 3, 5]),
            ('-e "foo|bar"', [1, 2, 3, 4, 5, 8], [0, 1, 2, 3, 4, 5, 8]),
            ("-e foo -e bar", [1, 2, 3, 4, 5, 8], [0, 1, 2, 3, 4, 5, 8]),
            ("-i -e FOO", [1, 2, 3, 5, 7, 8], [0, 1, 2, 3, 5, 7, 8]),
            ("-w -e foo", [1, 2, 3, 5, 8], [1, 2, 3, 5, 8]),
            ('-e "foo.*::.*bar"', [5], [5]),
            ("-e ::", [5, 6], [5, 6]),
            ('-e "foo|::"', [0, 1, 2, 3, 5, 6, 8], [0, 1, 2, 3, 5, 6, 8]),
        ]
        for arguments, inv_expected, scan_expected in cases:
            inv_rows = _query_grep_proto(client, name, arguments=arguments, use_inverted_index=True)
            scan_rows = _query_grep_proto(client, name, arguments=arguments, use_inverted_index=False)
            assert [r["id"] for r in inv_rows] == inv_expected, (text_type, arguments)
            assert [r["id"] for r in scan_rows] == scan_expected, (text_type, arguments)

        count_rows = _query_grep_proto(client, name, arguments="-c -e foo", expr="id == 8", use_inverted_index=True)
        assert len(count_rows) == 1 and count_rows[0]["matches"] == {"count": 2}

        exists_rows = _query_grep_proto(client, name, arguments="-q -e foo", expr="id == 8", use_inverted_index=True)
        assert len(exists_rows) == 1 and exists_rows[0]["matches"] == {}

        max_rows = _query_grep_proto(client, name, arguments="-m 1 -e foo", expr="id == 8", use_inverted_index=True)
        assert len(max_rows) == 1
        assert max_rows[0]["matches"]["items"] == [
            {"type": "match", "text": "foo\n", "line_number": 2, "absolute_offset": 6, "starts": [0], "ends": [3]}
        ]

        ctx_rows = _query_grep_proto(client, name, arguments="-A 1 -B 1 -e foo", expr="id == 8", use_inverted_index=True)
        assert len(ctx_rows) == 1
        assert [item["type"] for item in ctx_rows[0]["matches"]["items"]] == ["context", "match", "match", "context"]

    @pytest.mark.tags(CaseLabel.L1)
    def test_grep_inverted_index_large_text_lob_and_reload(self):
        """Verify inline + external LOB TEXT documents and persistence across release/load."""
        client = self._client()
        name = self._create_collection(client, DataType.TEXT, enable_match=True)
        padding = "padding word " * 6000  # > 70 KiB, stored as LOB
        rows = [
            self._row(0, f"{padding}\nfoobar\n{padding}"),
            self._row(1, f"{padding}\nfoo\n{padding}"),
            self._row(2, "short foo"),
            self._row(3, "short foobar"),
        ]
        self.insert(client, name, rows)
        self.flush(client, name)
        self.release_collection(client, name)
        self.load_collection(client, name)

        expected_offset = len(padding) + 1
        for _ in range(2):
            inv_rows = _query_grep_proto(client, name, arguments="-e foo", use_inverted_index=True)
            assert [r["id"] for r in inv_rows] == [1, 2]
            assert inv_rows[0]["matches"]["items"] == [
                {
                    "type": "match",
                    "text": "foo\n",
                    "line_number": 2,
                    "absolute_offset": expected_offset,
                    "starts": [0],
                    "ends": [3],
                }
            ]
            self.release_collection(client, name)
            self.load_collection(client, name)

    @pytest.mark.tags(CaseLabel.L1)
    @pytest.mark.parametrize("text_type", [DataType.VARCHAR, DataType.TEXT])
    def test_grep_inverted_index_sealed_growing_and_dml(self, text_type):
        """Verify mixed sealed (inverted index) + growing (scan fallback) segments and delete/upsert visibility."""
        client = self._client()
        name = self._create_collection(client, text_type, enable_match=True)
        self.insert(
            client,
            name,
            [
                self._row(0, "foobar"),
                self._row(1, "foo"),
                self._row(2, "ordinary"),
                self._row(3, "foo"),
            ],
        )
        self.flush(client, name)
        self.release_collection(client, name)
        self.load_collection(client, name)

        self.insert(client, name, [self._row(10, "foobar"), self._row(11, "foo")])
        mixed = _query_grep_proto(client, name, arguments="-e foo", use_inverted_index=True)
        assert sorted(r["id"] for r in mixed) == [1, 3, 10, 11]

        self.delete(client, name, ids=[1])
        self.upsert(client, name, [self._row(2, "foo"), self._row(3, "ordinary")])
        after_dml = _query_grep_proto(client, name, arguments="-e foo", use_inverted_index=True)
        assert sorted(r["id"] for r in after_dml) == [2, 10, 11]

    @pytest.mark.tags(CaseLabel.L1)
    @pytest.mark.parametrize("text_type", [DataType.VARCHAR, DataType.TEXT])
    def test_grep_inverted_index_coexistence_with_ngram(self, text_type):
        """When both enable_match and NGRAM exist, use_inverted_index selects the text index while False uses NGRAM."""
        client = self._client()
        name = self._create_collection(client, text_type, enable_match=True)
        self.release_collection(client, name)
        ngram = client.prepare_index_params()
        ngram.add_index(
            field_name="text",
            index_name="text_ngram",
            index_type="NGRAM",
            params={"min_gram": 3, "max_gram": 4},
        )
        self.create_index(client, name, ngram)

        rows = [self._row(i, f"ordinary row {i}") for i in range(1050)]
        rows[0] = self._row(0, "foobar")
        rows[500] = self._row(500, "foo")
        rows[1000] = self._row(1000, "foobar")
        self.insert(client, name, rows)
        self.flush(client, name)
        assert self.wait_for_index_ready(client, name, "text_ngram", timeout=180)
        self.release_collection(client, name)
        self.load_collection(client, name)

        inv_rows = _query_grep_proto(client, name, arguments="-e foo", use_inverted_index=True)
        assert [r["id"] for r in inv_rows] == [500]

        ngram_rows = _query_grep_proto(client, name, arguments="-e foo", use_inverted_index=False)
        assert [r["id"] for r in ngram_rows] == [0, 500, 1000]

    @pytest.mark.tags(CaseLabel.L1)
    @pytest.mark.parametrize("text_type", [DataType.VARCHAR, DataType.TEXT])
    def test_grep_inverted_index_filter_and_limit(self, text_type):
        """Verify scalar filter composition, limit, and projected output fields."""
        client = self._client()
        name = self._create_collection(client, text_type, enable_match=True)
        rows = [
            self._row(i, "foobar" if i % 3 == 0 else ("foo" if i % 2 == 0 else "ordinary"), revision=i)
            for i in range(60)
        ]
        self.insert(client, name, rows)
        self.flush(client, name)
        self.release_collection(client, name)
        self.load_collection(client, name)

        expected_ids = [i for i in range(10, 50) if i % 3 != 0 and i % 2 == 0][:5]
        result = _query_grep_proto(
            client,
            name,
            arguments="-e foo",
            use_inverted_index=True,
            expr="revision >= 10 and revision < 50",
            output_fields=["id", "revision", "text"],
            limit=5,
        )
        assert [r["id"] for r in result] == expected_ids
        assert all(r["revision"] == r["id"] and r["text"] == "foo" for r in result)
