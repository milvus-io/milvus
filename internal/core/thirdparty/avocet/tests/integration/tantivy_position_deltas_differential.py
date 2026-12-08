# Copyright 2026 Zilliz
# SPDX-License-Identifier: Apache-2.0
"""Check C++ SIMD/scalar blocks against Tantivy's actual BitPacker4x dependency."""
import argparse
from pathlib import Path
import subprocess
import tempfile


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--native", required=True)
    parser.add_argument("--scalar", required=True)
    parser.add_argument("--tantivy", required=True)
    args = parser.parse_args()
    with tempfile.TemporaryDirectory(prefix="avocet-position-deltas-") as directory:
        blocks = str(Path(directory) / "blocks.bin")
        subprocess.run([args.tantivy, blocks], check=True, timeout=60)
        for binary in (args.native, args.scalar):
            subprocess.run([binary, blocks], check=True, timeout=60)


if __name__ == "__main__":
    main()
