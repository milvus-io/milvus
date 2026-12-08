#!/usr/bin/env python3
# Copyright 2026 Zilliz
# SPDX-License-Identifier: Apache-2.0
"""Compare the private fuzzy matcher with Tantivy's pinned Unicode automaton."""
import argparse
import itertools
import subprocess
import tempfile
from pathlib import Path
from tantivy_numeric_differential import MASK, compare_results, read_results, token


def distance(a, b):
    # Full-width, unbounded OSA DP: no band, saturation or early termination.
    older, previous = None, list(range(len(a) + 1))
    for i, right in enumerate(b, 1):
        current = [i] + [0] * len(a)
        for j, left in enumerate(a, 1):
            current[j] = min(previous[j] + 1, current[j - 1] + 1,
                             previous[j - 1] + (left != right))
            if i >= 2 and j >= 2 and a[j - 2] == right and left == b[i - 2]:
                current[j] = min(current[j], older[j - 2] + 1)
        older, previous = previous, current
    return previous[-1]


def words(alphabet, depth):
    return ["".join(w) for length in range(depth + 1)
            for w in itertools.product(alphabet, repeat=length)]


def fixtures():
    for label, keys in (("ascii", words("abc", 4)),
                        ("unicode", sorted(set(words("a中😀\0", 3) + ["é", "e\u0301", "\n", "\U0010ffff"]))),
                        ("transpositions", ["CA", "ABC", "ab", "bca", "abc", "cba", "ba", "abcd", "badc", "aab", "aba"])):
        yield label, [k.encode() for k in keys], [[d, q.encode()] for q in keys for d in range(3)]
    a, u = "a" * 257, "中😀" * 128
    keys = ["", "a", "b", a, a[:-1], a[:-2], a[:-3], a + "a", a[:-1] + "b",
            u, u[:-1], u[:-2], u + "中", u[:-2] + "😀中", "中😀"]
    queries = [[d, q.encode()] for q in ("", "a", "中😀", a, a[:-1], u, u[:-2]) for d in range(3)]
    yield "long", [k.encode() for k in keys], queries


def model(keys, queries):
    result, last, distances = [], None, []
    decoded = [key.decode() for key in keys]
    for edits, encoded in queries:
        term = encoded.decode()
        if term != last:
            distances = [distance(term, key) for key in decoded]
            last = term
        bits = sum(1 << i for i, d in enumerate(distances) if d <= edits)
        result.append([(bits >> bit) & MASK for bit in range(0, len(keys), 64)])
    return result


def run(args, directory):
    assert distance("ab", "ba") == 1 and distance("CA", "ABC") == 3
    assert distance("é", "e\u0301") == 2 and distance("中😀", "😀中") == 1
    total = pairs = 0
    for label, keys, queries in fixtures():
        source = directory / (label + ".input")
        with source.open("w") as out:
            out.write(f"{len(keys)} {len(queries)}\n")
            for key in keys: out.write(token(key) + "\n")
            for query in queries: out.write(" ".join(map(token, query)) + "\n")
        results = []
        for engine, program in (("native", args.native), ("automaton", args.reference)):
            target = directory / (label + "." + engine)
            completed = subprocess.run([program, str(source), str(target)], capture_output=True, text=True, timeout=300)
            if completed.returncode:
                raise RuntimeError(f"{label}: {engine} failed:\n{completed.stdout}\n{completed.stderr}")
            results.append(read_results(target, len(keys), len(queries)))
        rows = [[key] for key in keys]
        expected = model(keys, queries)
        compare_results(label, rows, queries, results[0], expected, ("native", "full OSA model"))
        compare_results(label, rows, queries, results[1], expected, ("Tantivy automaton", "full OSA model"))
        total += len(queries)
        pairs += len(queries) * len(keys)
        print(f"{label}: {len(queries)} queries over {len(keys)} keys agree", flush=True)
    print(f"All {total} fuzzy queries / {pairs} threshold decisions agree with pinned automaton and full OSA model.", flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--native", required=True)
    parser.add_argument("--reference", required=True)
    parser.add_argument("--work-dir", type=Path)
    args = parser.parse_args()
    if args.work_dir:
        args.work_dir.mkdir(parents=True, exist_ok=True)
        run(args, args.work_dir.resolve())
    else:
        with tempfile.TemporaryDirectory(prefix="avocet-fuzzy-") as directory:
            run(args, Path(directory))


if __name__ == "__main__":
    main()
