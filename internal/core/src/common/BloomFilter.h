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

#pragma once

#include <cstdint>
#include <memory>
#include <string>
#include <string_view>
#include <vector>

#include "nlohmann/json_fwd.hpp"
#include "xxhash.h"  // from xxhash/xxhash

namespace milvus {

extern const std::string UNSUPPORTED_BF_NAME;
extern const std::string BLOCKED_BF_NAME;
extern const std::string ALWAYS_TRUE_BF_NAME;

enum class BFType {
    Unsupported = 0,
    AlwaysTrue,  // empty bloom filter
    Blocked,
};

std::string
BFTypeToString(BFType type);

BFType
StringToBFType(std::string_view name);

class BloomFilter {
 public:
    virtual ~BloomFilter() = default;

    virtual BFType
    Type() const = 0;

    virtual uint64_t
    Cap() const = 0;

    virtual uint32_t
    K() const = 0;

    virtual void
    Add(const unsigned char* data, size_t len) = 0;

    virtual void
    Add(std::string_view data) = 0;

    virtual bool
    Test(const unsigned char* data, size_t len) const = 0;

    virtual bool
    Test(std::string_view data) const = 0;

    virtual nlohmann::json
    ToJson() const = 0;
};
using BloomFilterPtr = std::shared_ptr<BloomFilter>;

class BlockedBloomFilter : public BloomFilter {
 public:
    BlockedBloomFilter(uint64_t capacity, double fp);

    explicit BlockedBloomFilter(const nlohmann::json& data);

    BFType
    Type() const override {
        return BFType::Blocked;
    }

    uint64_t
    Cap() const override {
        return num_bits_;
    }

    uint32_t
    K() const override {
        return k_;
    }

    void
    Add(const uint8_t* data, size_t len) override {
        uint64_t hash = XXH3_64bits(data, len);
        AddHash(hash);
    }

    void
    Add(std::string_view data) override {
        uint64_t hash = XXH3_64bits(data.data(), data.size());
        AddHash(hash);
    }

    bool
    Test(const uint8_t* data, size_t len) const override {
        uint64_t hash = XXH3_64bits(data, len);
        return TestHash(hash);
    }

    bool
    Test(std::string_view data) const override {
        uint64_t hash = XXH3_64bits(data.data(), data.size());
        return TestHash(hash);
    }

    nlohmann::json
    ToJson() const override;

 private:
    void
    AddHash(uint64_t hash) {
        uint64_t h1 = hash;
        uint64_t h2 = hash >> 32;

        for (uint32_t i = 0; i < k_; ++i) {
            uint64_t combined_hash = h1 + i * h2;
            uint64_t bit_pos = combined_hash % num_bits_;
            uint64_t block_idx = bit_pos / 64;
            uint64_t bit_idx = bit_pos % 64;
            bits_[block_idx] |= (1ULL << bit_idx);
        }
    }

    bool
    TestHash(uint64_t hash) const {
        uint64_t h1 = hash;
        uint64_t h2 = hash >> 32;

        for (uint32_t i = 0; i < k_; ++i) {
            uint64_t combined_hash = h1 + i * h2;
            uint64_t bit_pos = combined_hash % num_bits_;
            uint64_t block_idx = bit_pos / 64;
            uint64_t bit_idx = bit_pos % 64;
            if ((bits_[block_idx] & (1ULL << bit_idx)) == 0) {
                return false;
            }
        }
        return true;
    }

 private:
    std::vector<uint64_t> bits_;
    uint64_t num_bits_;
    uint32_t k_;
};

class AlwaysTrueBloomFilter : public BloomFilter {
 public:
    BFType
    Type() const override {
        return BFType::AlwaysTrue;
    }

    uint64_t
    Cap() const override {
        return 0;
    }

    uint32_t
    K() const override {
        return 0;
    }

    void
    Add(const unsigned char* data, size_t len) override {
    }

    void
    Add(std::string_view data) override {
    }

    bool
    Test(const unsigned char* data, size_t len) const override {
        return true;
    }

    bool
    Test(std::string_view data) const override {
        return true;
    }

    nlohmann::json
    ToJson() const override;
};

extern const BloomFilterPtr g_always_true_bf;

BloomFilterPtr
NewBloomFilterWithType(uint64_t capacity, double fp, BFType type);

BloomFilterPtr
NewBloomFilterWithType(uint64_t capacity,
                       double fp,
                       std::string_view type_name);

BloomFilterPtr
BloomFilterFromJson(const nlohmann::json& data);

}  // namespace milvus
