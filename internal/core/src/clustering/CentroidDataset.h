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

// Copyright (C) 2019-2026 Zilliz. All rights reserved.

#pragma once

#include <algorithm>
#include <array>
#include <cmath>
#include <cstdint>
#include <cstring>
#include <limits>
#include <memory>
#include <string>
#include <string_view>
#include <type_traits>

#include "common/EasyAssert.h"
#include "common/Types.h"
#include "knowhere/dataset.h"
#include "knowhere/operands.h"

namespace milvus::clustering {

inline constexpr size_t kMCCNHeaderSize = 36;
inline constexpr uint32_t kMCCNFormatVersion = 1;
inline constexpr size_t kMCCCHeaderSize = 20;
inline constexpr uint32_t kMCCCFormatVersion = 1;

inline constexpr uint32_t kMCCNMetricUnspecified = 0;
inline constexpr uint32_t kMCCNMetricL2 = 1;
inline constexpr uint32_t kMCCNMetricIP = 2;
inline constexpr uint32_t kMCCNMetricCOSINE = 3;

struct MCCNHeader {
    int64_t count = 0;
    int64_t dim = 0;
    DataType data_type = DataType::NONE;
    uint32_t metric_code = kMCCNMetricUnspecified;
};

namespace detail {

inline const std::array<uint32_t, 256>&
Crc32cTable() {
    static const std::array<uint32_t, 256> table = [] {
        std::array<uint32_t, 256> t{};
        for (uint32_t i = 0; i < 256; ++i) {
            uint32_t c = i;
            for (int k = 0; k < 8; ++k) {
                c = (c & 1U) ? (0x82F63B78U ^ (c >> 1U)) : (c >> 1U);
            }
            t[i] = c;
        }
        return t;
    }();
    return table;
}

inline uint32_t
ComputeCrc32c(const uint8_t* data, size_t len) {
    const auto& table = Crc32cTable();
    uint32_t crc = 0xFFFFFFFFU;
    for (size_t i = 0; i < len; ++i) {
        crc = table[(crc ^ data[i]) & 0xFFU] ^ (crc >> 8U);
    }
    return crc ^ 0xFFFFFFFFU;
}

inline void
PutLE32(uint8_t* dst, uint32_t v) {
    dst[0] = static_cast<uint8_t>(v & 0xFFU);
    dst[1] = static_cast<uint8_t>((v >> 8U) & 0xFFU);
    dst[2] = static_cast<uint8_t>((v >> 16U) & 0xFFU);
    dst[3] = static_cast<uint8_t>((v >> 24U) & 0xFFU);
}

inline void
PutLE64(uint8_t* dst, uint64_t v) {
    for (int i = 0; i < 8; ++i) {
        dst[i] = static_cast<uint8_t>((v >> (i * 8)) & 0xFFU);
    }
}

inline uint32_t
GetLE32(const uint8_t* src) {
    return static_cast<uint32_t>(src[0]) |
           (static_cast<uint32_t>(src[1]) << 8U) |
           (static_cast<uint32_t>(src[2]) << 16U) |
           (static_cast<uint32_t>(src[3]) << 24U);
}

inline uint64_t
GetLE64(const uint8_t* src) {
    uint64_t v = 0;
    for (int i = 0; i < 8; ++i) {
        v |= static_cast<uint64_t>(src[i]) << (i * 8);
    }
    return v;
}

template <typename T>
constexpr DataType
CentroidDataType() {
    if constexpr (std::is_same_v<T, float>) {
        return DataType::VECTOR_FLOAT;
    } else if constexpr (std::is_same_v<T, knowhere::fp16>) {
        return DataType::VECTOR_FLOAT16;
    } else {
        static_assert(std::is_same_v<T, knowhere::bf16>);
        return DataType::VECTOR_BFLOAT16;
    }
}

inline uint32_t
MetricToCode(std::string_view metric) {
    if (metric == "L2" || metric == "l2") {
        return kMCCNMetricL2;
    }
    if (metric == "IP" || metric == "ip") {
        return kMCCNMetricIP;
    }
    if (metric == "COSINE" || metric == "cosine") {
        return kMCCNMetricCOSINE;
    }
    return kMCCNMetricUnspecified;
}

inline size_t
MCCNElementBytes(DataType dtype) {
    switch (dtype) {
        case DataType::VECTOR_FLOAT:
            return 4;
        case DataType::VECTOR_FLOAT16:
        case DataType::VECTOR_BFLOAT16:
            return 2;
        default:
            return 0;
    }
}

}  // namespace detail

// Encode K x Dim contiguous centroids into MCCN binary format (36-byte header + raw bytes).
template <typename T>
inline std::string
EncodeCentroidsMCCN(const T* data,
                    int64_t count,
                    int64_t dim,
                    std::string_view metric = "") {
    if (!data || count <= 0 || dim <= 0 ||
        static_cast<uint64_t>(count) >
            std::numeric_limits<size_t>::max() / sizeof(T) / dim) {
        ThrowInfo(DataFormatBroken, "invalid MCCN centroid geometry");
    }
    const size_t payload_bytes =
        static_cast<size_t>(count) * static_cast<size_t>(dim) * sizeof(T);
    std::string out(kMCCNHeaderSize + payload_bytes, '\0');
    auto* buf = reinterpret_cast<uint8_t*>(out.data());
    std::memcpy(buf, "MCCN", 4);
    detail::PutLE32(buf + 4, kMCCNFormatVersion);
    detail::PutLE64(buf + 8, static_cast<uint64_t>(count));
    detail::PutLE64(buf + 16, static_cast<uint64_t>(dim));
    detail::PutLE32(buf + 24,
                    static_cast<uint32_t>(detail::CentroidDataType<T>()));
    detail::PutLE32(buf + 28, detail::MetricToCode(metric));
    std::memcpy(buf + kMCCNHeaderSize, data, payload_bytes);
    const uint32_t crc =
        detail::ComputeCrc32c(buf + kMCCNHeaderSize, payload_bytes);
    detail::PutLE32(buf + 32, crc);
    return out;
}

// Encode K int64 cluster counts into MCCC binary format (20-byte header + int64[K]).
inline std::string
EncodeClusterCountsMCCC(const std::vector<int64_t>& counts) {
    if (counts.empty()) {
        ThrowInfo(DataFormatBroken, "empty MCCC cluster counts");
    }
    const size_t payload_bytes = counts.size() * sizeof(int64_t);
    std::string out(kMCCCHeaderSize + payload_bytes, '\0');
    auto* buf = reinterpret_cast<uint8_t*>(out.data());
    std::memcpy(buf, "MCCC", 4);
    detail::PutLE32(buf + 4, kMCCCFormatVersion);
    detail::PutLE64(buf + 8, static_cast<uint64_t>(counts.size()));
    auto* payload = buf + kMCCCHeaderSize;
    for (size_t i = 0; i < counts.size(); ++i) {
        if (counts[i] < 0) {
            ThrowInfo(DataFormatBroken, "negative MCCC cluster count");
        }
        detail::PutLE64(payload + i * 8, static_cast<uint64_t>(counts[i]));
    }
    detail::PutLE32(buf + 16, detail::ComputeCrc32c(payload, payload_bytes));
    return out;
}

// Parse & verify MCCN binary header + payload size + CRC32C.
inline MCCNHeader
ParseCentroidsMCCN(const uint8_t* data, size_t size) {
    if (!data || size < kMCCNHeaderSize ||
        std::memcmp(data, "MCCN", 4) != 0 ||
        detail::GetLE32(data + 4) != kMCCNFormatVersion) {
        ThrowInfo(DataFormatBroken, "invalid MCCN centroid file header");
    }
    MCCNHeader hdr;
    hdr.count = static_cast<int64_t>(detail::GetLE64(data + 8));
    hdr.dim = static_cast<int64_t>(detail::GetLE64(data + 16));
    hdr.data_type = static_cast<DataType>(detail::GetLE32(data + 24));
    hdr.metric_code = detail::GetLE32(data + 28);
    const uint32_t expected_crc = detail::GetLE32(data + 32);
    const size_t elem_bytes = detail::MCCNElementBytes(hdr.data_type);
    if (hdr.count <= 0 || hdr.dim <= 0 || elem_bytes == 0 ||
        static_cast<uint64_t>(hdr.count) >
            std::numeric_limits<size_t>::max() / elem_bytes / hdr.dim) {
        ThrowInfo(DataFormatBroken, "invalid MCCN centroid geometry");
    }
    const size_t payload_bytes =
        static_cast<size_t>(hdr.count) * static_cast<size_t>(hdr.dim) * elem_bytes;
    if (size - kMCCNHeaderSize != payload_bytes) {
        ThrowInfo(DataFormatBroken,
                  "MCCN centroid payload size mismatch: got {} want {}",
                  size - kMCCNHeaderSize,
                  payload_bytes);
    }
    const uint32_t actual_crc =
        detail::ComputeCrc32c(data + kMCCNHeaderSize, payload_bytes);
    if (actual_crc != expected_crc) {
        ThrowInfo(DataFormatBroken, "MCCN centroid checksum mismatch");
    }
    return hdr;
}

template <typename T>
inline knowhere::DataSetPtr
BuildTypedCentroidDatasetFromMCCN(const uint8_t* data, size_t size) {
    const auto hdr = ParseCentroidsMCCN(data, size);
    if (hdr.data_type != detail::CentroidDataType<T>()) {
        ThrowInfo(DataFormatBroken, "MCCN centroid dtype mismatch");
    }
    const size_t total_elems =
        static_cast<size_t>(hdr.count) * static_cast<size_t>(hdr.dim);
    auto vectors = std::make_unique<T[]>(total_elems);
    std::memcpy(vectors.get(),
                data + kMCCNHeaderSize,
                total_elems * sizeof(T));
    for (size_t i = 0; i < total_elems; ++i) {
        if (!std::isfinite(static_cast<float>(vectors[i]))) {
            ThrowInfo(DataFormatBroken, "nonfinite clustering centroid");
        }
    }
    return knowhere::GenResultDataSet(hdr.count, hdr.dim, std::move(vectors));
}

}  // namespace milvus::clustering
