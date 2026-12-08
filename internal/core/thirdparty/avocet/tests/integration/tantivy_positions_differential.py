#!/usr/bin/env python3
# Copyright 2026 Zilliz
# SPDX-License-Identifier: Apache-2.0
"""Compare native position blocks with actual Tantivy term frequencies/positions."""
import argparse
import random
import subprocess
import tempfile
from pathlib import Path


def fixtures():
    rows = [[0], [], [0, 0, 0], [1, 1, 2, 2, 7], [0, 0xffffffff - 2],
            [0xffffffff - 2, 0xffffffff - 2]]
    for count in (1, 3, 4, 5, 255, 256, 257, 511, 512, 513, 8191, 8192, 8193, 65536):
        rows += [list(range(count)), [17] * count, [i // 3 for i in range(count)]]
    yield "boundaries", rows
    rng = random.Random(1731)
    rows = []
    for count in range(301):
        rows.append(sorted(rng.randrange(1 << (count % 31 + 1)) for _ in range(count)))
    yield "random", rows
    yield "empty", [[] for _ in range(67)]
    yield "singleton", [[], [0, 0, 2, 2, 7], []]
    yield "singleton_position", [[], [5]]
    # More than 8,192 posting documents, with gaps in original row coordinates.
    yield "posting_groups", [([] if i % 7 == 0 else [i % 17] if i % 3 == 0 else [0, 0, i % 31]) for i in range(10001)]


def read_positions(path, expected_rows):
    lines = path.read_text().splitlines()
    assert len(lines) == expected_rows + 1 and int(lines[0]) == expected_rows, "invalid row count"
    result = []
    for line in lines[1:]:
        count, *positions = map(int, line.split())
        assert count == len(positions) and count <= 65536, "invalid position count"
        assert all(0 <= p <= 0xffffffff for p in positions), "invalid position value"
        assert positions == sorted(positions), "positions decrease"
        result.append(positions)
    return result


def compare(label, actual, expected):
    assert len(actual) == len(expected)
    for row, (a, e) in enumerate(zip(actual, expected)):
        assert a == e, f"{label}: position mismatch at row {row}; actual={a[:12]}, expected={e[:12]}"


def run(args, directory):
    total = positions = 0
    for label, rows in fixtures():
        source = directory / (label + ".input")
        with source.open("w") as output:
            output.write(str(len(rows)) + "\n")
            for row in rows: output.write(" ".join(map(str, [len(row), *row])) + "\n")
        for name, executable in (("native", args.native), ("tantivy", args.tantivy)):
            target = directory / (label + "." + name)
            completed = subprocess.run([executable, str(source), str(target)], capture_output=True, text=True, timeout=300)
            if completed.returncode:
                raise RuntimeError(f"{label}: {name} failed:\n{completed.stdout}\n{completed.stderr}")
            compare(label + " " + name, read_positions(target, len(rows)), rows)
        count = sum(map(len, rows))
        total += len(rows); positions += count
        print(f"{label}: {len(rows)} rows / {count} positions agree", flush=True)
    print(f"All {total} rows / {positions} positions agree with input model and actual Tantivy postings.", flush=True)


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
        with tempfile.TemporaryDirectory(prefix="avocet-positions-") as directory: run(args, Path(directory))


if __name__ == "__main__":
    main()
