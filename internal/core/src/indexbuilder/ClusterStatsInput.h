// Licensed to the LF AI & Data foundation under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

#pragma once

#include <cctype>
#include <cstdint>
#include <limits>
#include <map>
#include <memory>
#include <span>
#include <string>
#include <unordered_map>
#include <utility>
#include <vector>

#include <arrow/api.h>
#include <arrow/io/memory.h>
#include <parquet/arrow/reader.h>
#include <parquet/file_reader.h>
#include <parquet/metadata.h>

#include "common/EasyAssert.h"
#include "knowhere/comp/cluster_data.h"
#include "storage/ChunkManager.h"

namespace milvus::indexbuilder {

namespace detail {

inline int64_t
ParseStrictPositiveInt64(const std::string& s, const char* label) {
    if (s.empty() || std::isspace(static_cast<unsigned char>(s.front()))) {
        ThrowInfo(DataFormatBroken, "malformed MCLV footer {}", label);
    }
    size_t pos = 0;
    int64_t val = 0;
    try {
        val = std::stoll(s, &pos, 10);
    } catch (...) {
        ThrowInfo(DataFormatBroken, "malformed MCLV footer {}", label);
    }
    if (pos != s.size() || val <= 0) {
        ThrowInfo(DataFormatBroken, "malformed MCLV footer {}", label);
    }
    return val;
}

inline int
Base64Sextet(unsigned char ch) {
    if (ch >= 'A' && ch <= 'Z') {
        return static_cast<int>(ch - 'A');
    }
    if (ch >= 'a' && ch <= 'z') {
        return static_cast<int>(ch - 'a') + 26;
    }
    if (ch >= '0' && ch <= '9') {
        return static_cast<int>(ch - '0') + 52;
    }
    if (ch == '+') {
        return 62;
    }
    if (ch == '/') {
        return 63;
    }
    return -1;
}

inline std::vector<uint8_t>
DecodeBase64Strict(const std::string& b64) {
    if (b64.empty() || (b64.size() % 4) != 0) {
        ThrowInfo(DataFormatBroken, "invalid base64 MCLV summary length");
    }
    std::vector<uint8_t> out;
    out.reserve((b64.size() / 4) * 3);
    for (size_t i = 0; i < b64.size(); i += 4) {
        const bool last_block = (i + 4 == b64.size());
        const int v0 = Base64Sextet(static_cast<unsigned char>(b64[i]));
        const int v1 = Base64Sextet(static_cast<unsigned char>(b64[i + 1]));
        if (v0 < 0 || v1 < 0) {
            ThrowInfo(DataFormatBroken,
                      "invalid base64 character in MCLV summary");
        }
        out.push_back(static_cast<uint8_t>((v0 << 2) | (v1 >> 4)));

        if (b64[i + 2] == '=') {
            if (!last_block || b64[i + 3] != '=' || (v1 & 0x0F) != 0) {
                ThrowInfo(DataFormatBroken,
                          "invalid base64 padding in MCLV summary");
            }
            continue;
        }
        const int v2 = Base64Sextet(static_cast<unsigned char>(b64[i + 2]));
        if (v2 < 0) {
            ThrowInfo(DataFormatBroken,
                      "invalid base64 character in MCLV summary");
        }
        out.push_back(static_cast<uint8_t>(((v1 & 0x0F) << 4) | (v2 >> 2)));

        if (b64[i + 3] == '=') {
            if (!last_block || (v2 & 0x03) != 0) {
                ThrowInfo(DataFormatBroken,
                          "invalid base64 padding in MCLV summary");
            }
            continue;
        }
        const int v3 = Base64Sextet(static_cast<unsigned char>(b64[i + 3]));
        if (v3 < 0) {
            ThrowInfo(DataFormatBroken,
                      "invalid base64 character in MCLV summary");
        }
        out.push_back(static_cast<uint8_t>(((v2 & 0x03) << 6) | v3));
    }
    return out;
}

inline std::vector<std::pair<int32_t, int32_t>>
DecodeMCLVSummaryBase64(const std::string& b64, int64_t expected_rows) {
    if (expected_rows <= 0) {
        ThrowInfo(DataFormatBroken,
                  "invalid expected MCLV row count {}",
                  expected_rows);
    }
    const auto raw = DecodeBase64Strict(b64);
    constexpr size_t kStride = 8;
    if (raw.empty() || (raw.size() % kStride) != 0) {
        ThrowInfo(DataFormatBroken,
                  "invalid MCLV summary byte length {}",
                  raw.size());
    }
    const size_t n = raw.size() / kStride;
    std::vector<std::pair<int32_t, int32_t>> entries;
    entries.reserve(n);
    int32_t prev_id = 0;
    int64_t total = 0;
    for (size_t i = 0; i < n; ++i) {
        const size_t off = i * kStride;
        const uint32_t u_cid = static_cast<uint32_t>(raw[off]) |
                               (static_cast<uint32_t>(raw[off + 1]) << 8) |
                               (static_cast<uint32_t>(raw[off + 2]) << 16) |
                               (static_cast<uint32_t>(raw[off + 3]) << 24);
        const uint32_t u_cnt = static_cast<uint32_t>(raw[off + 4]) |
                               (static_cast<uint32_t>(raw[off + 5]) << 8) |
                               (static_cast<uint32_t>(raw[off + 6]) << 16) |
                               (static_cast<uint32_t>(raw[off + 7]) << 24);
        const int32_t cid = static_cast<int32_t>(u_cid);
        const int32_t cnt = static_cast<int32_t>(u_cnt);
        if (cid <= 0 || cid == std::numeric_limits<int32_t>::max() ||
            cnt <= 0 || cid <= prev_id) {
            ThrowInfo(DataFormatBroken,
                      "invalid MCLV summary entry {} (cid={}, cnt={})",
                      i,
                      cid,
                      cnt);
        }
        prev_id = cid;
        total += static_cast<int64_t>(cnt);
        entries.emplace_back(cid, cnt);
    }
    if (total != expected_rows) {
        ThrowInfo(DataFormatBroken,
                  "MCLV summary row sum {} != expected {}",
                  total,
                  expected_rows);
    }
    return entries;
}

}  // namespace detail

// Parquet MCLV wire contract shared with internal/util/clusterparquet:
//   - Single-file, single-column Parquet (<log_id>.parquet):
//     col 0: cluster_local_id (INT32 NOT NULL, strictly 0 < id < INT32_MAX, rows == expected_rows)
//   - Footer key_value_metadata:
//     cluster.mclv.format_version = "1"
//     cluster.mclv.group_id       = "<positive int64>"
//     cluster.mclv.num_rows       = "<expected_rows>"
//     cluster.mclv.summary        = "<Base64 LE (cid int32, cnt int32) pairs>"
inline void
AppendClusterStats(std::span<const uint8_t> bytes,
                   size_t expected_rows,
                   knowhere::ClusterData& result,
                   int64_t expected_group_id = 0) {
    if (expected_group_id < 0) {
        ThrowInfo(DataFormatBroken,
                  "invalid expected MCLV group_id {}",
                  expected_group_id);
    }
    if (bytes.size() < 12 || expected_rows == 0) {
        ThrowInfo(DataFormatBroken, "invalid or empty MCLV Parquet buffer");
    }
    auto buffer = std::make_shared<arrow::Buffer>(
        bytes.data(), static_cast<int64_t>(bytes.size()));
    auto input = std::make_shared<arrow::io::BufferReader>(buffer);

    try {
        parquet::ReaderProperties reader_props =
            parquet::default_reader_properties();
        reader_props.set_page_checksum_verification(true);
        auto pq_reader = parquet::ParquetFileReader::Open(input, reader_props);
        auto meta = pq_reader->metadata();
        if (!meta || meta->num_columns() != 1 ||
            meta->num_rows() != static_cast<int64_t>(expected_rows)) {
            ThrowInfo(
                DataFormatBroken,
                "MCLV Parquet shape mismatch (cols={}, rows={}, expected={})",
                meta ? meta->num_columns() : -1,
                meta ? meta->num_rows() : -1,
                expected_rows);
        }
        const auto kv = meta->key_value_metadata();
        if (!kv) {
            ThrowInfo(DataFormatBroken,
                      "missing MCLV Parquet footer key_value_metadata");
        }
        std::unordered_map<std::string, std::string> kv_map;
        for (int64_t i = 0; i < kv->size(); ++i) {
            kv_map.emplace(kv->key(i), kv->value(i));
        }
        if (kv_map["cluster.mclv.format_version"] != "1") {
            ThrowInfo(DataFormatBroken, "unsupported MCLV format_version");
        }
        const int64_t group_id = detail::ParseStrictPositiveInt64(
            kv_map["cluster.mclv.group_id"], "group_id");
        const int64_t footer_rows = detail::ParseStrictPositiveInt64(
            kv_map["cluster.mclv.num_rows"], "num_rows");
        if (footer_rows != static_cast<int64_t>(expected_rows) ||
            kv_map["cluster.mclv.summary"].empty()) {
            ThrowInfo(DataFormatBroken,
                      "invalid MCLV footer metadata invariants");
        }
        if (expected_group_id > 0 && group_id != expected_group_id) {
            ThrowInfo(DataFormatBroken,
                      "MCLV footer group_id {} does not match segment "
                      "cluster_group_id {}",
                      group_id,
                      expected_group_id);
        }
        const auto summary_entries = detail::DecodeMCLVSummaryBase64(
            kv_map["cluster.mclv.summary"], footer_rows);

        std::unique_ptr<parquet::arrow::FileReader> reader;
        auto st = parquet::arrow::FileReader::Make(
            arrow::default_memory_pool(), std::move(pq_reader), &reader);
        if (!st.ok() || !reader) {
            ThrowInfo(DataFormatBroken,
                      "cannot open Arrow reader on MCLV Parquet: {}",
                      st.ToString());
        }

        std::shared_ptr<arrow::Table> table;
        st = reader->ReadTable({0}, &table);
        if (!st.ok() || !table || table->num_columns() != 1 ||
            table->num_rows() != static_cast<int64_t>(expected_rows)) {
            ThrowInfo(DataFormatBroken,
                      "failed reading MCLV cluster_local_id column: {}",
                      st.ToString());
        }
        const auto& chunked = table->column(0);
        if (!chunked || chunked->type()->id() != arrow::Type::INT32 ||
            chunked->null_count() != 0) {
            ThrowInfo(DataFormatBroken,
                      "MCLV cluster_local_id column must be non-null INT32");
        }
        std::map<int32_t, int64_t> actual_hist;
        for (const auto& chunk : chunked->chunks()) {
            const auto& arr = static_cast<const arrow::Int32Array&>(*chunk);
            if (arr.null_count() != 0) {
                ThrowInfo(DataFormatBroken,
                          "unexpected null in MCLV cluster_local_id");
            }
            const int32_t* raw = arr.raw_values();
            const int64_t n = arr.length();
            for (int64_t i = 0; i < n; ++i) {
                const int32_t id = raw[i];
                if (id <= 0 || id == std::numeric_limits<int32_t>::max()) {
                    ThrowInfo(
                        DataFormatBroken,
                        "invalid MCLV cluster_local_id {} at chunk row {}",
                        id,
                        i);
                }
                ++actual_hist[id];
                result.cluster_ids.push_back(id);
                result.cluster_distances.push_back(0.0F);
            }
        }
        if (actual_hist.size() != summary_entries.size()) {
            ThrowInfo(DataFormatBroken,
                      "MCLV decoded column histogram ({} buckets) does not "
                      "match footer summary ({} buckets)",
                      actual_hist.size(),
                      summary_entries.size());
        }
        auto it = actual_hist.begin();
        for (const auto& [want_cid, want_cnt] : summary_entries) {
            if (it->first != want_cid ||
                it->second != static_cast<int64_t>(want_cnt)) {
                ThrowInfo(DataFormatBroken,
                          "MCLV decoded column count mismatch for "
                          "cluster_local_id {} (got={}, want={})",
                          want_cid,
                          it->second,
                          want_cnt);
            }
            ++it;
        }
    } catch (const SegcoreError&) {
        throw;
    } catch (const std::exception& e) {
        ThrowInfo(DataFormatBroken, "corrupt MCLV Parquet file: {}", e.what());
    }
}

inline std::shared_ptr<const knowhere::ClusterData>
ReadClusterStats(storage::ChunkManager& manager,
                 const std::vector<std::string>& paths,
                 int64_t expected_rows,
                 int64_t expected_group_id = 0) {
    if (paths.size() != 1 || paths[0].empty() || expected_rows <= 0) {
        ThrowInfo(DataFormatBroken,
                  "normal Vector L2 segment requires exactly 1 non-empty MCLV "
                  "Parquet file");
    }
    const auto& path = paths[0];
    const auto size = manager.Size(path);
    // Guard against corrupted oversized metadata (16 bytes/row upper bound + 64 MiB footer headroom).
    constexpr uint64_t kHeadroom = 64ULL * 1024ULL * 1024ULL;
    if (size < 12 ||
        static_cast<uint64_t>(size) >
            kHeadroom + static_cast<uint64_t>(expected_rows) * 16ULL) {
        ThrowInfo(DataFormatBroken,
                  "MCLV Parquet file size {} is out of range",
                  size);
    }
    std::vector<uint8_t> bytes(size);
    if (manager.Read(path, bytes.data(), size) != size) {
        ThrowInfo(FileReadFailed, "short MCLV Parquet file read");
    }
    auto result = std::make_shared<knowhere::ClusterData>();
    result->cluster_ids.reserve(expected_rows);
    result->cluster_distances.reserve(expected_rows);
    AppendClusterStats(
        bytes, static_cast<size_t>(expected_rows), *result, expected_group_id);
    if (result->cluster_ids.size() != static_cast<size_t>(expected_rows)) {
        ThrowInfo(DataFormatBroken,
                  "MCLV Parquet does not cover all {} vector rows",
                  expected_rows);
    }
    return result;
}

}  // namespace milvus::indexbuilder
