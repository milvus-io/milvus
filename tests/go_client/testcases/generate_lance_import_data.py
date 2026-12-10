#!/usr/bin/env python3
# Licensed to the LF AI & Data foundation under one
# or more contributor license agreements. See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership. The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License. You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""Write a Lance dataset with three versions for the Lance bulk-import e2e test.

    v1: rows [0, n)              written
    v2: rows [n, 2n)             appended
    v3: rows with id < deleted   deleted

Columns use Lance's native types: vectors are fixed_size_list<float32, dim>.
"score" is null on every 7th row, "tag" on every 5th, "doc" on every 4th and
"labels" on every 9th. "$meta" holds the dynamic fields as a JSON object and is
null on every 6th row. Credentials come from the environment (MINIO_ADDRESS,
MINIO_ACCESS_KEY, MINIO_SECRET_KEY), never from argv.
"""

import argparse
import json
import os

import lance
import pyarrow as pa


def make_table(start: int, n: int, dim: int) -> pa.Table:
    ids = list(range(start, start + n))
    values = pa.array([float(j) for i in ids for j in range(i, i + dim)], type=pa.float32())
    return pa.table(
        {
            "id": pa.array(ids, type=pa.int64()),
            "score": pa.array([None if i % 7 == 0 else i * 0.5 for i in ids], type=pa.float64()),
            "tag": pa.array([None if i % 5 == 0 else f"t{i % 100}" for i in ids], type=pa.string()),
            "embedding": pa.FixedSizeListArray.from_arrays(values, dim),
            "doc": pa.array(
                [None if i % 4 == 0 else json.dumps({"n": i, "s": f"d{i}"}) for i in ids], type=pa.string()
            ),
            "labels": pa.array(
                [None if i % 9 == 0 else [f"l{i % 10}", f"m{i}"][: i % 3] for i in ids],
                type=pa.large_list(pa.large_string()),
            ),
            "sparse": pa.array(
                [{"indices": [i % 1000, 1000 + i], "values": [0.5, 1.5]} for i in ids],
                type=pa.struct([("indices", pa.list_(pa.uint32())), ("values", pa.list_(pa.float32()))]),
            ),
            "unused": pa.array(ids, type=pa.int32()),
            "$meta": pa.array([None if i % 6 == 0 else f'{{"parity": {i % 2}}}' for i in ids], type=pa.string()),
        }
    )


def main() -> None:
    parser = argparse.ArgumentParser(description="Generate a versioned Lance dataset on MinIO")
    parser.add_argument("s3_uri")
    parser.add_argument("--rows", type=int, required=True, help="rows per write")
    parser.add_argument("--deleted", type=int, required=True, help="v3 deletes rows with id below this")
    parser.add_argument("--dim", type=int, default=8)
    parser.add_argument("--format", help="Lance file format, such as 2.1 or legacy; Lance's default when absent")
    args = parser.parse_args()

    storage_options = {
        "aws_access_key_id": os.environ.get("MINIO_ACCESS_KEY", "minioadmin"),
        "aws_secret_access_key": os.environ.get("MINIO_SECRET_KEY", "minioadmin"),
        "aws_endpoint": f"http://{os.environ.get('MINIO_ADDRESS', 'localhost:9000')}",
        "aws_region": "us-east-1",
        "allow_http": "true",
    }
    lance.write_dataset(
        make_table(0, args.rows, args.dim),
        args.s3_uri,
        mode="overwrite",
        storage_options=storage_options,
        data_storage_version=args.format,
    )
    lance.write_dataset(
        make_table(args.rows, args.rows, args.dim), args.s3_uri, mode="append", storage_options=storage_options
    )
    ds = lance.dataset(args.s3_uri, storage_options=storage_options)
    ds.delete(f"id < {args.deleted}")

    counts = []
    for v in (1, 2, 3):
        counts.append(lance.dataset(args.s3_uri, version=v, storage_options=storage_options).count_rows())
    latest = lance.dataset(args.s3_uri, storage_options=storage_options).version
    print(f"OK latest={latest} v1={counts[0]} v2={counts[1]} v3={counts[2]}")


if __name__ == "__main__":
    main()
