#!/usr/bin/env python3
# Copyright 2026 Zilliz
# SPDX-License-Identifier: Apache-2.0
"""Compare native regex with RE2 filtering real Tantivy terms/block postings."""
import argparse
import re
import subprocess
import tempfile
from pathlib import Path
from tantivy_numeric_differential import (MASK, TANTIVY_TEXT_LIMIT, compare_results,
                                         read_results, token, utf8_fixture)


def postings(rows):
    result = {}
    for row, keys in enumerate(rows):
        for key in keys:
            result[key] = result.get(key, 0) | (1 << row)
    return result


def read_terms(path, rows):
    lines = path.read_text().splitlines()
    assert lines and int(lines[0]) == rows, "wrong dump row count"
    result = {}
    for line in lines[1:]:
        key, *words = line.split()
        key = b"" if key == "-" else bytes.fromhex(key)
        key.decode("utf8")
        assert key not in result, "duplicate term"
        assert len(words) == (rows + 63) // 64 and all(len(w) == 16 for w in words), "wrong posting width"
        words = [int(w, 16) for w in words]
        assert all(0 <= word <= MASK for word in words), "invalid posting word"
        bits = sum(word << (i * 64) for i, word in enumerate(words))
        assert bits and bits >> rows == 0, "invalid posting rows"
        result[key] = bits
    return result


def model(rows, patterns):
    terms = [(key.decode(), bits) for key, bits in postings(rows).items()]
    results = []
    for pattern in patterns:
        regex = re.compile(pattern, re.DOTALL)
        matched = 0
        for key, bits in terms:
            if regex.search(key):
                matched |= bits
        results.append([(matched >> bit) & MASK for bit in range(0, len(rows), 64)])
    return results


def fixture(profile):
    if profile == "long-pattern":
        texts = ["x" * 2048, "😀" * 128, "中" * 512]
        rows = [[], [b""]] + [[s.encode()] for text in texts for s in (text, "a" + text + "z")]
    else:
        rows, _ = utf8_fixture(profile)
        if profile == "unicode":
            rows += [[v.encode()] for v in ("a\nb", "a\0b", "a\nb\nc", "b\n", "ABC",
                                            "É", "[x]", "(a)", "aaab", "abc", "中😀", "12")]
    expressions = {p: p for p in ("", ".", "a", "^a", "(?i)a", "(?i)é", "中.", "😀+",
                                  "e\u0301", "(?m)^b$", "(?-s:.)", "[0-9]+", "[^a-z]",
                                  "(ab|bc)+", "a{0,3}", "\0", "a\0b", ".{2}", "a.b")}
    expressions[r"\Aa.*b\z"] = r"\Aa.*b\Z"
    expressions[r"\A\z"] = r"\A\Z"
    quote = lambda text: "".join(("\\" if c in r"\.+*?()|[]{}^$" else "") + c for c in text)
    terms = sorted(postings(rows))
    selected = {0, 1, 510, 511, 512, 513, 1023, 1024, len(terms) - 1} | set(
        range(0, len(terms), max(1, len(terms) // 24)))
    for index in sorted(selected):
        if 0 <= index < len(terms):
            text = terms[index].decode()
            for count in (1, 2, 7, 16):
                literal = quote(text[:count])
                expressions[literal] = literal
                expressions["^" + literal] = "^" + literal
                expressions[literal + r"\z"] = literal + r"\Z"
                expressions[r"\A" + literal + r"\z"] = r"\A" + literal + r"\Z"
    if profile == "long-pattern":
        for text in texts:
            literal = quote(text)
            expressions[literal] = literal
            expressions[r"\A" + literal + r"\z"] = r"\A" + literal + r"\Z"
    patterns = sorted(expressions)
    return rows, [[6, p.encode()] for p in patterns], [expressions[p] for p in patterns]


def write_fixture(path, rows, queries):
    with path.open("w") as out:
        out.write(f"9 {len(rows)} {len(queries)}\n")
        for values in rows:
            out.write(" ".join(map(token, [len(values), *values])) + "\n")
        for query in queries:
            out.write(" ".join(map(token, query)) + "\n")


def run(args, directory):
    total = differences = ordinary = 0
    for profile in ("unicode", "prefix", "empty", "singleton", "oversized", "long-pattern"):
        label = "utf8-regex-" + profile
        rows, queries, models = fixture(profile)
        source, dump_input, dump = [directory / (label + suffix) for suffix in (".input", ".dump-input", ".terms")]
        requests, native, reference = [directory / (label + suffix) for suffix in (".queries", ".native", ".reference")]
        write_fixture(source, rows, queries)
        write_fixture(dump_input, rows, [])
        requests.write_text(str(len(queries)) + "\n" + "\n".join(token(q[1]) for q in queries) + "\n")
        for command in ([args.native, str(source), str(native)],
                        [args.tantivy, str(dump_input), str(dump), "--dump-terms"],
                        [args.reference, str(requests), str(dump), str(reference)]):
            completed = subprocess.run(command, capture_output=True, text=True, timeout=300)
            if completed.returncode:
                raise RuntimeError(f"{label}: {command[0]} failed:\n{completed.stdout}\n{completed.stderr}")
        kept = [[key for key in keys if len(key) <= TANTIVY_TEXT_LIMIT] for keys in rows]
        assert read_terms(dump, len(rows)) == postings(kept), "Tantivy term/posting export differs from input model"
        actual = read_results(native, len(rows), len(queries))
        expected = read_results(reference, len(rows), len(queries))
        full_model, kept_model = model(rows, models), model(kept, models)
        compare_results(label, rows, queries, actual, full_model, ("native", "Python model"))
        compare_results(label, rows, queries, expected, kept_model, ("Tantivy terms + RE2", "Python token model"))
        if profile == "oversized":
            divergent = sum(a != b for a, b in zip(actual, expected))
            assert divergent > 0, "lost token-drop negative cases"
            differences += divergent
            print(f"{label}: {divergent}/{len(queries)} known token-drop differences", flush=True)
        else:
            compare_results(label, rows, queries, actual, expected, ("native", "Tantivy terms + RE2"))
            ordinary += len(queries)
            print(f"{label}: {len(rows)} rows, {len(queries)} queries agree", flush=True)
        total += len(queries)
    print(f"Checked {total} regex queries: {ordinary} ordinary/long-pattern agreements, "
          f"{differences} known token-drop differences; all term/posting exports verified.", flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("native", "tantivy", "reference"):
        parser.add_argument("--" + name, required=True)
    parser.add_argument("--work-dir", type=Path)
    args = parser.parse_args()
    if args.work_dir:
        args.work_dir.mkdir(parents=True, exist_ok=True)
        run(args, args.work_dir.resolve())
    else:
        with tempfile.TemporaryDirectory(prefix="avocet-regex-") as directory:
            run(args, Path(directory))


if __name__ == "__main__":
    main()
