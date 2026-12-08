#!/usr/bin/env python3
# Copyright 2026 Zilliz
# SPDX-License-Identifier: Apache-2.0
"""Compare complete Utf8 Fuzzy query row sets against real Tantivy and full OSA."""
import argparse
import subprocess
import tempfile
from pathlib import Path
from fuzzy_matcher_differential import distance, fixtures as matcher_fixtures
from tantivy_numeric_differential import MASK, compare_results, read_results, token


def fixtures():
    for label, keys, queries in matcher_fixtures():
        rows = [[], *[[key] for key in keys]]
        # Overlapping postings, duplicates within one row, union across query terms.
        rows += [[key, keys[(i + 1) % len(keys)], key] for i, key in enumerate(keys)]
        queries = [[7, d, 1, term] for d, term in queries]
        queries += [[7, d, len(terms), *terms] for d in range(3)
                    for terms in ([], [b""], keys[:8], [keys[-1], keys[-1]],
                                  [keys[1], keys[-1]], [b"missing-token", b"absent-token"])]
        yield label, rows, queries
    rows = [[] if i % 17 == 0 else [f"term{i:04}".encode(), b"common", b"common"]
            for i in range(1201)]
    queries = [[7, d, len(terms), *terms] for d in range(3)
               for terms in ([], [b""], [b"term0000"], [b"term1024", b"term0001"],
                             [b"term9999"], [b"commno"], [b"absent"], [b"common"] * 257)]
    yield "blocks-and-postings", rows, queries
    for label, rows in (("empty", [[] for _ in range(67)]), ("singleton", [[b"ab"]])):
        yield label, rows, [[7, d, len(terms), *terms] for d in range(3)
                            for terms in ([], [b""], [b"ab"], [b"ba"], [b"ab", b"ba"])]


def model(rows, queries):
    decoded = [[key.decode() for key in row] for row in rows]
    distances, result = {}, []
    for op, edits, count, *terms in queries:
        assert op == 7 and edits in (0, 1, 2) and count == len(terms)
        terms = [term.decode() for term in terms]
        def matches(key, term):
            pair = key, term
            if pair not in distances:
                distances[pair] = distance(key, term)
            return distances[pair] <= edits
        bits = sum(1 << row for row, keys in enumerate(decoded)
                   if any(matches(key, term) for key in keys for term in terms))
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
            completed = subprocess.run([program, str(path), str(target)],
                                       capture_output=True, text=True, timeout=300)
            if completed.returncode:
                raise RuntimeError(f"{label}: {engine} failed:\n{completed.stdout}\n{completed.stderr}")
            actual = read_results(target, len(rows), len(queries))
            compare_results(label, rows, queries, actual, expected, (engine, "full OSA model"))
        print(f"{label}: {len(queries)} queries over {len(rows)} rows agree", flush=True)
        total += len(queries)
        cases += 1
    print(f"All {total} Fuzzy queries in {cases} corpora agree with real Tantivy and full OSA model.", flush=True)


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
        with tempfile.TemporaryDirectory(prefix="avocet-fuzzy-query-") as directory:
            run(args, Path(directory))


if __name__ == "__main__":
    main()
