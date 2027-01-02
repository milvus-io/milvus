// Copyright (C) 2019-2020 Zilliz. All rights reserved.
//
// Licensed under the Apache License, Version 2.0 (the "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software distributed under the License
// is distributed on an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express
// or implied. See the License for the specific language governing permissions and limitations under the License

#include "common/BloomFilter.h"

#include <algorithm>
#include <cmath>
#include <stdexcept>

#include "common/EasyAssert.h"
#include "log/Log.h"
#include "nlohmann/json.hpp"

namespace milvus {

const std::string UNSUPPORTED_BF_NAME = "Unsupported BloomFilter";
const std::string BLOCKED_BF_NAME = "BlockedBloomFilter";
const std::string ALWAYS_TRUE_BF_NAME = "AlwaysTrueBloomFilter";

std::string
BFTypeToString(BFType type) {
    switch (type) {
        case BFType::Blocked:
            return BLOCKED_BF_NAME;
        case BFType::AlwaysTrue:
            return ALWAYS_TRUE_BF_NAME;
        default:
            return UNSUPPORTED_BF_NAME;
    }
}

BFType
StringToBFType(std::string_view name) {
    if (name == BLOCKED_BF_NAME) {
        return BFType::Blocked;
    }
    if (name == ALWAYS_TRUE_BF_NAME) {
        return BFType::AlwaysTrue;
    }
    return BFType::Unsupported;
}

BlockedBloomFilter::BlockedBloomFilter(uint64_t capacity, double fp) {
    double m = -static_cast<double>(capacity) * std::log(fp) /
               (std::log(2.0) * std::log(2.0));
    num_bits_ = static_cast<uint64_t>(std::ceil(m));

    double k = (m / capacity) * std::log(2.0);
    k_ = std::max(1u, static_cast<uint32_t>(std::round(k)));

    size_t num_blocks = (num_bits_ + 63) / 64;
    bits_.resize(num_blocks, 0);

    LOG_DEBUG("Created BlockedBloomFilter: capacity={}, fp={}, bits={}, k={}",
              capacity,
              fp,
              num_bits_,
              k_);
}

BlockedBloomFilter::BlockedBloomFilter(const nlohmann::json& data) {
    if (!data.contains("bits") || !data.contains("num_bits") ||
        !data.contains("k")) {
        ThrowInfo(ErrorCode::DataFormatBroken,
                  "{}",
                  std::string("Invalid JSON for BlockedBloomFilter: "
                              "missing required fields"));
    }

    bits_ = data["bits"].get<std::vector<uint64_t>>();
    num_bits_ = data["num_bits"].get<uint64_t>();
    k_ = data["k"].get<uint32_t>();
}

nlohmann::json
BlockedBloomFilter::ToJson() const {
    nlohmann::json data;
    data["type"] = BFTypeToString(Type());
    data["bits"] = bits_;
    data["num_bits"] = num_bits_;
    data["k"] = k_;
    return data;
}

nlohmann::json
AlwaysTrueBloomFilter::ToJson() const {
    nlohmann::json data;
    data["type"] = BFTypeToString(Type());
    return data;
}

const BloomFilterPtr g_always_true_bf =
    std::make_shared<AlwaysTrueBloomFilter>();

BloomFilterPtr
NewBloomFilterWithType(uint64_t capacity, double fp, BFType type) {
    switch (type) {
        case BFType::Blocked:
            return std::make_shared<BlockedBloomFilter>(capacity, fp);
        case BFType::AlwaysTrue:
            return g_always_true_bf;
        default:
            LOG_WARN(
                "Unsupported bloom filter type {}, falling back to BlockedBF",
                static_cast<int>(type));
            return std::make_shared<BlockedBloomFilter>(capacity, fp);
    }
}

BloomFilterPtr
NewBloomFilterWithType(uint64_t capacity,
                       double fp,
                       std::string_view type_name) {
    BFType type = StringToBFType(type_name);
    return NewBloomFilterWithType(capacity, fp, type);
}

BloomFilterPtr
BloomFilterFromJson(const nlohmann::json& data) {
    if (!data.contains("type")) {
        ThrowInfo(
            ErrorCode::DataFormatBroken,
            "{}",
            std::string("JSON data for bloom filter missing 'type' field"));
    }

    std::string type_str = data["type"].get<std::string>();
    BFType type = StringToBFType(type_str);

    switch (type) {
        case BFType::Blocked:
            return std::make_shared<BlockedBloomFilter>(data);
        case BFType::AlwaysTrue:
            return g_always_true_bf;
        default:
            ThrowInfo(
                ErrorCode::Unsupported,
                "{}",
                std::string("Unsupported bloom filter type: " + type_str));
    }
}

}  // namespace milvus
