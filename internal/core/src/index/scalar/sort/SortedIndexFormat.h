// Licensed to the LF AI & Data foundation under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

#pragma once

#include <charconv>
#include <cstdint>
#include <string>
#include <string_view>

#include "common/EasyAssert.h"
#include "common/Types_fwd.h"
#include "index/Meta.h"
#include "nlohmann/json.hpp"

namespace milvus::index::sort_format {

// Engine 7 and later select globally sorted STL_SORT blocks within the existing V3 container.
inline constexpr int32_t kMinBlockedEngineVersion = 7;
inline constexpr uint32_t kBlockedFormatVersion = 1;
inline constexpr std::string_view kForwardBlocks = "sort_forward_blocks";
inline constexpr std::string_view kStartOrdinal = "start_ordinal";
inline constexpr std::string_view kStartRow = "start_row";
inline constexpr size_t kDefaultBlockBytes = 8ULL << 20;
inline constexpr size_t kReadBatchBytes = 8ULL << 20;
inline constexpr size_t kMaxConcurrentBatches = 4;
inline constexpr size_t kRowsPerBlock = 16384;
inline constexpr std::string_view kBlockVersion = "sort_block_version";
inline constexpr std::string_view kBlocks = "sort_blocks";
inline constexpr std::string_view kValueType = "sort_value_type";
inline constexpr std::string_view kValidCount = "valid_count";
inline constexpr std::string_view kBounds = "bounds";

// Select the typed numeric decoder; TIMESTAMPTZ shares the int64
// representation.
template <typename F>
decltype(auto)
DispatchPackedNumeric(DataType type, F&& function) {
    switch (type) {
        case DataType::BOOL:
            return function.template operator()<bool>();
        case DataType::INT8:
            return function.template operator()<int8_t>();
        case DataType::INT16:
            return function.template operator()<int16_t>();
        case DataType::INT32:
            return function.template operator()<int32_t>();
        case DataType::INT64:
        case DataType::TIMESTAMPTZ:
            return function.template operator()<int64_t>();
        case DataType::FLOAT:
            return function.template operator()<float>();
        case DataType::DOUBLE:
            return function.template operator()<double>();
        default:
            ThrowInfo(DataTypeInvalid,
                      "unsupported sorted value type {}",
                      static_cast<int>(type));
    }
}

inline int32_t
EngineVersion(const nlohmann::json& params) {
    const auto it = params.find(SCALAR_INDEX_ENGINE_VERSION);
    if (it == params.end()) {
        return 0;
    }
    int64_t version = -1;
    if (it->is_string()) {
        const auto& str = it->get_ref<const std::string&>();
        const auto end = str.data() + str.size();
        const auto parsed = std::from_chars(str.data(), end, version);
        if (parsed.ec != std::errc{} || parsed.ptr != end) {
            ThrowInfo(DataFormatBroken, "malformed sorted engine version");
        }
    } else if (it->is_number_integer()) {
        if (it->is_number_unsigned() && it->get<uint64_t>() > INT32_MAX) {
            ThrowInfo(Unsupported,
                      "unsupported sorted engine version {}",
                      it->dump());
        }
        version = it->get<int64_t>();
    }
    if (version < 0) {
        ThrowInfo(
            DataFormatBroken, "invalid sorted engine version {}", it->dump());
    }
    if (version > INT32_MAX) {
        ThrowInfo(Unsupported, "unsupported sorted engine version {}", version);
    }
    return static_cast<int32_t>(version);
}

inline std::string
BlockEntry(size_t block, std::string_view name) {
    return "sort_" + std::to_string(block) + "_" + std::string(name);
}

inline constexpr std::string_view kIndexData = "index_data";
inline constexpr std::string_view kIndexLength = "index_length";
inline constexpr std::string_view kLegacyNumRows = "index_num_rows";
inline constexpr std::string_view kNumRows = "num_rows";
inline constexpr std::string_view kLegacyNested = "is_nested_index";
inline constexpr std::string_view kNested = "is_nested";
inline constexpr std::string_view kValidBitset = "valid_bitset";
inline constexpr std::string_view kIdxToOffsets = "idx_to_offsets";
// Optional numeric metadata of the single-cell V3 layout. When true, every
// null row of idx_to_offsets holds -1 and every valid row holds a position in
// [0, index_length). Builders write it only for maps they build with this
// property. Older builders did not write it, and their maps can break either
// half of it, so a loader checks the map of a file without it.
inline constexpr std::string_view kIdxToOffsetsExact = "idx_to_offsets_exact";
inline constexpr std::string_view kVersion = "version";

// Version 1 and 2 share one byte layout. String and posting offsets are stored
// modulo 2^32 (see SortedStringOffsetTable). Version 2 is written only when at
// least one stored offset wrapped, so readers that predate wrapped offsets
// reject the payload instead of misreading it. Old writers produced wrapped
// offsets under version 1, so readers treat both versions the same way.
inline constexpr uint32_t kStringVersion = 1;
inline constexpr uint32_t kStringWrappedVersion = 2;

inline constexpr bool
IsSupportedStringVersion(uint32_t version) {
    return version == kStringVersion || version == kStringWrappedVersion;
}

inline constexpr uint64_t kStringMagic = 0x5354524E47534F52ULL;

}  // namespace milvus::index::sort_format
