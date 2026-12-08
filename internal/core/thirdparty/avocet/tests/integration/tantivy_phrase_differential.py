#!/usr/bin/env python3
# Copyright 2026 Zilliz
# SPDX-License-Identifier: Apache-2.0
"""Compare native cached phrase positions with Cartesian assignments and actual Tantivy."""
import argparse
import itertools
import random
import subprocess
import tempfile
from collections import Counter
from pathlib import Path


def model(row, clauses, slop):
    if not clauses:
        return False
    unique = [set(values) for values in row]
    if any(len(unique[term]) < count for term, count in Counter(t for t, _ in clauses).items()):
        return False
    for selected in itertools.product(*(unique[term] for term, _ in clauses)):
        if any(clauses[i][0] == clauses[j][0] and selected[i] == selected[j]
               for i in range(len(clauses)) for j in range(i)):
            continue
        adjusted = [position - offset for position, (_, offset) in zip(selected, clauses)]
        if max(adjusted) - min(adjusted) <= slop:
            return True
    return False


def fixtures():
    rows = []
    for a in range(8):
        for b in range(8):
            rows.append([[p for p in range(3) if mask & (1 << p)] for mask in (a, b, (a + 2*b) % 8)])
    queries = [(0, [])] + [(0, [(t, 3)]) for t in range(3)]
    for count in (2, 3):
        for terms in itertools.product(range(3), repeat=count):
            for offsets in (list(range(count)), list(reversed(range(count))), [1]*count, [2*i for i in range(count)]):
                for slop in (0, 1, 2, 4):
                    queries.append((slop, list(zip(terms, offsets))))
    yield "small", rows, queries
    rng = random.Random(17291)
    rows = [[sorted(rng.randrange(20) for _ in range(rng.randrange(5))) for _ in range(3)] for _ in range(211)]
    queries = [(rng.randrange(12), [(rng.randrange(3), rng.randrange(10)) for _ in range(rng.randrange(6))]) for _ in range(151)]
    yield "random", rows, queries
    rows = [[[] if i % 7 == 0 else [0, 0, 2], [] if i % 5 == 0 else [1], [] if i % 3 == 0 else [2, 2]] for i in range(10001)]
    queries = [(0, []), (0, [(2, 0)]), (0, [(0, 0), (1, 1)]), (2, [(1, 0), (0, 1)]),
               (1, [(0, 0), (0, 1)]), (0, [(0, 0), (1, 1), (2, 2)]),
               (1, [(0, 0), (1, 1), (2, 2)]), (2, [(1, 1), (0, 0), (2, 2)])]
    yield "posting_groups", rows, queries
    rows = [[list(range(65536)), [65535], [0, 65535]], [[17]*8193, [18], []], [[], [], []]]
    queries = [(0, [(0, 0), (1, 0)]), (0, [(0, 0), (1, 1)]), (0, [(1, 0), (0, 1)]),
               (1, [(1, 0), (0, 1)]), (0, [(0, 0), (1, 0), (2, 0)]), (10, [(1, 0), (1, 1)])]
    yield "position_groups", rows, queries
    high = 0xffffffff - 5
    rows = [[[high-3, high], [high-1], [high]], [[0], [high], [0, high]], [[high, high], [high], [high]]]
    queries = [(slop, clauses) for slop in (0, 1, 5, 0xffffffff) for clauses in
               ([(0, 0), (1, 1)], [(0, 0), (0, 3)], [(0, 0), (1, 1), (2, 3)], [(2, 0), (0, 3)])]
    yield "high_positions", rows, queries
    yield "absent", [[[], [], []] for _ in range(3)], [(0, []), (0, [(0, 0)]), (9, [(0, 0), (1, 1)])]


def read_results(path, queries, rows):
    lines = path.read_text().splitlines()
    assert len(lines) == queries + 1 and lines[0] == f"{queries} {rows}", "invalid result dimensions"
    assert all(len(line) == rows and set(line) <= {"0", "1"} for line in lines[1:]), "invalid result bitmap"
    return lines[1:]


def compare(label, actual, expected):
    assert len(actual) == len(expected), "query count differs"
    for q, (a, e) in enumerate(zip(actual, expected)):
        assert a == e, f"{label}: query {q} differs at row {next(i for i, (x, y) in enumerate(zip(a, e)) if x != y)}"


def self_test():
    assert model([[0], [1]], [(0, 0), (1, 1)], 0)
    assert not model([[0, 0]], [(0, 0), (0, 1)], 0xffffffff)
    assert model([[0, 1]], [(0, 0), (0, 1)], 0)
    assert not model([[0]], [], 0)
    try:
        compare("negative", ["0"], ["1"])
    except AssertionError:
        pass
    else:
        raise AssertionError("comparison accepted a wrong result")
    with tempfile.TemporaryDirectory() as directory:
        path = Path(directory) / "result"
        for text in ("1 1\n2\n", "2 1\n1\n", "1 1\n11\n", "1 1\n1\n0\n"):
            path.write_text(text)
            try:
                read_results(path, 1, 1)
            except AssertionError:
                continue
            raise AssertionError("accepted malformed result")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--native", required=True)
    parser.add_argument("--tantivy", required=True)
    args = parser.parse_args()
    self_test()
    total = 0
    with tempfile.TemporaryDirectory(prefix="avocet-phrase-") as directory:
        root = Path(directory)
        for label, rows, queries in fixtures():
            source = root / (label + ".input")
            with source.open("w") as output:
                output.write(f"{len(rows)} {len(rows[0])} {len(queries)}\n")
                for row in rows:
                    for values in row:
                        output.write(" ".join(map(str, [len(values), *values])) + "\n")
                for slop, clauses in queries:
                    output.write(" ".join(map(str, [slop, len(clauses), *(n for pair in clauses for n in pair)])) + "\n")
            expected = ["".join("1" if model(row, clauses, slop) else "0" for row in rows) for slop, clauses in queries]
            for name, executable in (("native", args.native), ("tantivy", args.tantivy)):
                result = root / (label + "." + name)
                completed = subprocess.run([executable, str(source), str(result)], capture_output=True, text=True, timeout=300)
                if completed.returncode:
                    raise RuntimeError(f"{label}: {name} failed:\n{completed.stdout}\n{completed.stderr}")
                compare(label + " " + name, read_results(result, len(queries), len(rows)), expected)
            total += len(rows)*len(queries)
            print(f"{label}: {len(rows)} rows / {len(queries)} queries agree", flush=True)
    print(f"All {total} row/query decisions agree with Cartesian assignments and actual Tantivy.", flush=True)


if __name__ == "__main__":
    main()
