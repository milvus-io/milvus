# Copyright 2026 Zilliz
# SPDX-License-Identifier: Apache-2.0
import tempfile
import unittest
from pathlib import Path
from tantivy_numeric_differential import key_results, compare_results, read_results, token, utf8_results, utf8_fixture, prefix_fixture, suffix_fixture, contains_fixture, fixtures, REFERENCE_STATE_LIMIT_LABELS, TANTIVY_TEXT_LIMIT


from tantivy_positions_differential import read_positions, compare as compare_positions
from tantivy_match_differential import model as match_model
from tantivy_fuzzy_differential import model as fuzzy_model
from tantivy_regex_differential import model as regex_model, read_terms, postings


class DriverTest(unittest.TestCase):
    def test_byte_model(self):
        rows = [[], [b""], [b"\0", b"\xff"], [b"\0"], [b"a\0b"]]
        queries = [[0, 1, b""], [0, 1, b"\0"], [1, 0, b"", 0, b""],
                   [1, 2, b"", 1, b"\0"], [1, 1, b"\xff", 1, b"\0"],
                   [1, 2, b"\0", 1, b"\0"]]
        self.assertEqual(key_results(rows, queries), [[2], [12], [30], [12], [0], [0]])
        self.assertEqual([token(v) for v in (8, b"", b"\0\xff")], ["8", "-", "00ff"])

    def test_unicode_model(self):
        rows = [[], [b""], ["é".encode()], ["e\u0301".encode()], [b"a\0b"], ["😀".encode()]]
        queries = [[0, 1, "é".encode()], [0, 1, "e\u0301".encode()], [0, 1, b"a\0b"],
                   [1, 1, "é".encode(), 1, "😀".encode()]]
        self.assertEqual(utf8_results(rows, queries), [[4], [8], [16], [36]])
        with self.assertRaises(UnicodeDecodeError):
            utf8_results([[b"\xff"]], [[0, 0]])
        # The limit is bytes, and dropped tokens do not create indexed prefixes.
        key = ("中" * 21843 + "é").encode()
        self.assertEqual(len(key), TANTIVY_TEXT_LIMIT + 1)
        rows = [[key], [b"a"]]
        queries = [[0, 1, key], [1, 0, b"", 0, b""]]
        self.assertEqual(utf8_results(rows, queries), [[1], [3]])
        kept = [[k for k in row if len(k) <= TANTIVY_TEXT_LIMIT] for row in rows]
        self.assertEqual(utf8_results(kept, queries), [[0], [2]])
        for profile in ("unicode", "prefix", "empty", "singleton", "oversized"):
            rows, queries = utf8_fixture(profile)
            for row in rows:
                for key in row:
                    key.decode("utf-8")
            for query in queries:
                for key in query:
                    if isinstance(key, bytes):
                        key.decode("utf-8")

    def test_prefix_model(self):
        rows = [[], [b""], [b"a\0x"], [b"ab"], [b".*literal"], ["😀x".encode()]]
        queries = [[2, b""], [2, b"a"], [2, b"a\0"], [2, b".*"], [2, "😀".encode()]]
        self.assertEqual(utf8_results(rows, queries), [[62], [12], [4], [16], [32]])
        rows, queries = prefix_fixture("limit")
        self.assertEqual(utf8_results(rows, queries), [[1]])

    def test_suffix_model(self):
        rows = [[], [b""], [b"a\0x"], [b"ax"], [b"literal.*"], ["x😀".encode()]]
        queries = [[3, b""], [3, b"x"], [3, b"\0x"], [3, b".*"], [3, "😀".encode()]]
        self.assertEqual(utf8_results(rows, queries), [[62], [12], [4], [16], [32]])
        rows, queries = suffix_fixture("limit")
        self.assertEqual(utf8_results(rows, queries), [[1]])

    def test_contains_model(self):
        rows = [[], [b""], [b"a\0x"], [b"ax"], [b"x.*y"], ["x😀y".encode()], [b"abababa"]]
        queries = [[4, b""], [4, b"x"], [4, b"\0"], [4, b".*"], [4, "😀".encode()], [4, b"ababa"]]
        self.assertEqual(utf8_results(rows, queries), [[126], [60], [4], [16], [32], [64]])
        rows, queries = contains_fixture("limit")
        self.assertEqual(utf8_results(rows, queries), [[1]])
        cases = list(fixtures("contains"))
        self.assertEqual(sum(len(q) for _, _, (_, q) in cases),
                         sum(len(contains_fixture(p)[1]) for p in
                             ("unicode", "prefix", "empty", "singleton", "oversized", "limit")))
        rejected = [q for _, label, (_, q) in cases if label in REFERENCE_STATE_LIMIT_LABELS]
        self.assertEqual(len(rejected), 5)
        self.assertTrue(all(len(q) == 1 for q in rejected))

    def test_like_model(self):
        rows = [[], [b""], [b"a\0x"], [b"ax"], [b"x.*y"], ["x😀y".encode()],
                ["e\u0301".encode()], ["é".encode()], [b"%"]]
        queries = [[5, p.encode()] for p in ("%", "", "_", "a_", "a%x", "%.*%", "_😀_", "e_", "é", r"\%")]
        self.assertEqual(utf8_results(rows, queries), [[510], [2], [384], [8], [12], [16], [32], [64], [128], [256]])
        self.assertEqual(key_results([["😀".encode()]], [[5, b"_"]]), [[0]])
        self.assertEqual(utf8_results([["😀".encode()]], [[5, b"_"]]), [[1]])
        with self.assertRaisesRegex(ValueError, "trailing LIKE escape"):
            utf8_results([[]], [[5, b"bad\\"]])

    def test_regex_model(self):
        rows = [[], [b""], [b"ab"], [b"ab\n"], [b"a\nb"], ["😀".encode()], [b"xABz"]]
        patterns = ["", "ab", r"ab\Z", r"\Aab\Z", "a.b", "(?i)ab", "(?-s:.)"]
        self.assertEqual(regex_model(rows, patterns), [[126], [12], [4], [4], [16], [76], [124]])
        self.assertEqual(regex_model([["😀".encode()]], [r"\A.\Z"]), [[1]])

    def test_positions_results(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "positions"
            path.write_text("3\n0\n3 0 0 1\n1 4294967295\n")
            self.assertEqual(read_positions(path, 3), [[], [0, 0, 1], [0xffffffff]])
            for text in ("", "2\n0\n", "1\n2 0\n", "1\n1 -1\n", "1\n1 4294967296\n", "1\n2 1 0\n"):
                path.write_text(text)
                with self.assertRaises(AssertionError): read_positions(path, 1)
        with self.assertRaisesRegex(AssertionError, "row 1"):
            compare_positions("flipped", [[], [0, 1]], [[], [0, 0]])

    def test_match_model(self):
        rows = [[], [b"a"], [b"a", b"a"], [b"b"], [b"a", b"b"]]
        queries = [[8, 0, 0], [8, 0, 1, b"a"], [8, 2, 2, b"a", b"a"],
                   [8, 2, 2, b"a", b"b"], [8, 3, 3, b"a", b"a", b"b"],
                   [8, 2, 2, b"a", b"missing"], [8, 0xffffffff, 1, b"a"]]
        self.assertEqual(match_model(rows, queries), [[0], [22], [22], [16], [16], [0], [0]])
        with self.assertRaises(AssertionError):
            match_model(rows, [[8, -1, 0]])
        with self.assertRaises(AssertionError):
            match_model(rows, [[8, 1, 2, b"a"]])

    def test_fuzzy_model(self):
        rows = [[], [b""], [b"ab"], [b"ba", b"ba"], [b"CA"], [b"ABC"], ["中😀".encode()]]
        queries = [[7, 2, 0], [7, 0, 1, b""], [7, 0, 1, b"ab"],
                   [7, 1, 1, b"ab"], [7, 2, 1, b"CA"],
                   [7, 0, 2, b"ba", b"ABC"], [7, 1, 1, "😀中".encode()]]
        self.assertEqual(fuzzy_model(rows, queries), [[0], [2], [4], [12], [94], [40], [64]])
        with self.assertRaises(AssertionError):
            fuzzy_model(rows, [[7, 256, 0]])
        with self.assertRaises(AssertionError):
            fuzzy_model(rows, [[7, 1, 2, b"a"]])
        with self.assertRaises(UnicodeDecodeError):
            fuzzy_model(rows, [[7, 1, 1, b"\xff"]])

    def test_term_dump(self):
        rows = [[], [b""], [b"a", b"a"]]
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "terms"
            path.write_text("3\n- 0000000000000002\n61 0000000000000004\n")
            self.assertEqual(read_terms(path, 3), postings(rows))
            for text in ("2\n", "3\n61 0000000000000008\n", "3\n61 0000000000000000\n",
                         "3\n61 0000000000000001 0000000000000000\n",
                         "3\n61 0000000000000001\n61 0000000000000002\n"):
                path.write_text(text)
                with self.assertRaises(AssertionError):
                    read_terms(path, 3)

    def test_negative_control(self):
        rows, queries = [[], [b"a"]], [[0, 1, b"a"]]
        with self.assertRaisesRegex(AssertionError, "query 0, row 1"):
            compare_results("flipped", rows, queries, [[0]], [[2]], ("native", "tantivy"))
        # Agreement of both executables alone must not defeat the independent model.
        compare_results("both wrong", rows, queries, [[0]], [[0]], ("native", "tantivy"))
        with self.assertRaisesRegex(AssertionError, "byte model=True"):
            compare_results("both wrong", rows, queries, [[0]], key_results(rows, queries),
                            ("engines", "byte model"))

    def test_malformed_results(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "result"
            for text in ("", "0 0\n", "4\n", "10000000000000000\n"):
                path.write_text(text)
                with self.assertRaises(AssertionError):
                    read_results(path, 2, 1)
            path.write_text("2\n")
            self.assertEqual(read_results(path, 2, 1), [[2]])


if __name__ == "__main__":
    unittest.main()
