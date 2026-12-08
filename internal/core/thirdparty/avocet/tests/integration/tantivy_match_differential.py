#!/usr/bin/env python3
# Copyright 2026 Zilliz
# SPDX-License-Identifier: Apache-2.0
"""Compare Utf8 Match clause thresholds with actual Tantivy BooleanQuery."""
import argparse
import itertools
import random
import subprocess
import tempfile
from pathlib import Path
from tantivy_numeric_differential import MASK, compare_results, read_results, token


def fixtures():
    keys = [b"", b"a", b"b", b"c", b"missing", "é".encode(), "中😀".encode(), b"a\0b"]
    rows = [[], *[[k] for k in keys[:-1]], *[[a, b, a] for a in keys for b in keys if a <= b]]
    rng = random.Random(731)
    rows += [rng.choices(keys[:-1], k=rng.randrange(0, 8)) for _ in range(257)]
    clauses = [list(c) for n in range(4) for c in itertools.product(keys[:3], repeat=n)]
    clauses += [rng.choices(keys, k=rng.randrange(0, 16)) for _ in range(100)]
    queries = [[8, minimum, len(c), *c] for c in clauses
               for minimum in sorted({0, 1, 2, len(c), len(c) + 1, 0xffffffff})]
    yield "clauses", rows, queries
    yield "empty", [[] for _ in range(65)], queries[:100]
    for label, count in (("u8", 255), ("u16", 256), ("u16-max", 65535), ("u32", 65536)):
        rows = [[], [b"a"], [b"b"], [b"a", b"a", b"b"], [b"c"]]
        clauses = [b"a"] * count + [b"b", b"missing"]
        queries = [[8, minimum, len(clauses), *clauses]
                   for minimum in (0, count - 1, count, count + 1, count + 2, 0xffffffff)]
        yield label, rows, queries
    keys = [f"term{i:04}".encode() for i in range(4101)]
    rows = [[key, keys[(i + 1) % len(keys)]] for i, key in enumerate(keys)]
    queries = [[8, minimum, len(keys), *keys] for minimum in (1, 2, 3)]
    queries += [[8, minimum, 4, keys[0], keys[0], keys[512], b"missing"] for minimum in (2, 3, 4)]
    yield "posting-batches", rows, queries


def model(rows, queries):
    indexed = [set(row) for row in rows]
    result = []
    for op, minimum, count, *terms in queries:
        assert op == 8 and 0 <= minimum <= 0xffffffff and count == len(terms)
        bits = sum(1 << row for row, keys in enumerate(indexed)
                   if sum(term in keys for term in terms) >= max(1, minimum))
        result.append([(bits >> bit) & MASK for bit in range(0, len(rows), 64)])
    return result


def run(args, directory):
    total = cases = 0
    for label, rows, queries in fixtures():
        path = directory / (label + ".input")
        with path.open("w") as output:
            output.write(f"9 {len(rows)} {len(queries)}\n")
            for row in rows: output.write(" ".join(map(token, [len(row), *row])) + "\n")
            for query in queries: output.write(" ".join(map(token, query)) + "\n")
        expected = model(rows, queries)
        for engine, program in (("native", args.native), ("tantivy", args.tantivy)):
            target = directory / (label + "." + engine)
            completed = subprocess.run([program, str(path), str(target)], capture_output=True, text=True, timeout=300)
            if completed.returncode:
                raise RuntimeError(f"{label}: {engine} failed:\n{completed.stdout}\n{completed.stderr}")
            actual = read_results(target, len(rows), len(queries))
            compare_results(label, rows, queries, actual, expected, (engine, "clause model"))
        print(f"{label}: {len(queries)} queries over {len(rows)} rows agree", flush=True)
        total += len(queries)
        cases += 1
    print(f"All {total} Match queries in {cases} corpora agree with actual Tantivy and independent clause model.", flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--native", required=True)
    parser.add_argument("--tantivy", required=True)
    parser.add_argument("--work-dir", type=Path)
    args = parser.parse_args()
    if args.work_dir:
        args.work_dir.mkdir(parents=True, exist_ok=True)
        run(args, args.work_dir.resolve())
    else:
        with tempfile.TemporaryDirectory(prefix="avocet-match-") as directory:
            run(args, Path(directory))


if __name__ == "__main__":
    main()
