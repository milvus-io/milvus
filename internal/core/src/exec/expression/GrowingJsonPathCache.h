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

#include <bit>
#include <chrono>
#include <cstdint>
#include <memory>
#include <span>
#include <string>
#include <vector>

namespace milvus {
class Json;
}

namespace milvus::exec {

// Owns a scalar value, never a parser/document reference. Unknown is a cache
// miss; Invalid is a successful extraction of no compatible numeric value.
struct CachedJsonNumber {
    enum class Kind : uint8_t { Unknown, Invalid, Int64, Uint64, Double };
    uint64_t bits{0};
    Kind kind{Kind::Unknown};

    static CachedJsonNumber
    Signed(int64_t value) {
        return {std::bit_cast<uint64_t>(value), Kind::Int64};
    }
    static CachedJsonNumber
    Unsigned(uint64_t value) {
        return {value, Kind::Uint64};
    }
    static CachedJsonNumber
    Floating(double value) {
        return {std::bit_cast<uint64_t>(value), Kind::Double};
    }
    bool
    error() const {
        return kind == Kind::Unknown || kind == Kind::Invalid;
    }
    const CachedJsonNumber&
    value() const {
        return *this;
    }
    bool
    is_int64() const {
        return kind == Kind::Int64;
    }
    bool
    is_uint64() const {
        return kind == Kind::Uint64;
    }
    int64_t
    get_int64() const {
        return std::bit_cast<int64_t>(bits);
    }
    uint64_t
    get_uint64() const {
        return bits;
    }
    double
    get_double() const {
        return std::bit_cast<double>(bits);
    }
};

class GrowingJsonPathCache {
 public:
    class Path;
    // A request-local copy: parsing and comparisons never hold the path mutex.
    class Batch {
     public:
        Batch(bool eligible,
              uint64_t segment,
              int64_t field,
              const std::string& pointer,
              int64_t start,
              const int32_t* offsets,
              size_t size) noexcept;
        CachedJsonNumber
        Read(size_t position,
             const milvus::Json& json,
             const std::string& pointer);
        void
        Flush() noexcept;

     private:
        std::shared_ptr<Path> path_;
        int64_t start_;
        const int32_t* offsets_;
        std::vector<CachedJsonNumber> values_;
        bool dirty_{false};
    };
    using Handle = std::shared_ptr<Path>;
    using Clock = std::chrono::steady_clock;

    static GrowingJsonPathCache&
    Instance();
    GrowingJsonPathCache();
    ~GrowingJsonPathCache();
    GrowingJsonPathCache(const GrowingJsonPathCache&) = delete;
    GrowingJsonPathCache&
    operator=(const GrowingJsonPathCache&) = delete;

    // Startup configuration. Reconfiguration retires entries; pinned readers
    // keep their reservations until their final reference is released.
    void
    Configure(bool enabled, size_t max_bytes, std::chrono::seconds idle);
    Handle
    Acquire(uint64_t segment, int64_t field, const std::string& pointer);
    void
    RemoveSegment(uint64_t segment) noexcept;
    size_t
    MemoryUsage() const;

    // Offsets are absolute segment rows; nullptr denotes [start, start+size).
    static void
    GetBatch(const Handle& path,
             int64_t start,
             const int32_t* offsets,
             std::span<CachedJsonNumber> values) noexcept;
    static void
    PutBatch(const Handle& path,
             int64_t start,
             const int32_t* offsets,
             std::span<const CachedJsonNumber> values) noexcept;

 private:
    friend class GrowingJsonPathCacheTestPeer;
    struct Impl;
    std::unique_ptr<Impl> impl_;
};

}  // namespace milvus::exec
