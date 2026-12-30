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

#include <chrono>
#include <functional>
#include <memory>
#include <optional>
#include <span>
#include <variant>
#include <vector>

#include "common/Schema.h"
#include "pb/schema.pb.h"

namespace folly {
class Executor;
}

namespace milvus::segcore {

namespace update_detail {
struct Int64Predicate;
}

struct UpdateAssignment {
    FieldId field;
    proto::schema::UpdateLiteral literal;
};

using UpdateString = std::shared_ptr<const std::string>;
using UpdateArray = std::shared_ptr<const proto::schema::ScalarField>;
using UpdateValue = std::variant<std::monostate,
                                 bool,
                                 int8_t,
                                 int16_t,
                                 int32_t,
                                 int64_t,
                                 float,
                                 double,
                                 UpdateString,
                                 UpdateArray>;

// One store per physical segment. Absence means native base fallback;
// monostate is a visible SET NULL. Variable-length lookup results own their data.
class UpdatesRecord {
 public:
    struct Options {
        size_t sorted_batch_size = 500000;
        // A supplied executor must outlive this record and its queued work.
        folly::Executor* build_executor = nullptr;
        // Optional immutable storage for a sealed INT64 part. The factory
        // copies the image and returns its read-only mapping with ownership.
        using MapPart = std::function<std::shared_ptr<const uint8_t>(
            const uint8_t*, size_t)>;
        MapPart map_part = {};
        uint32_t gc_min_redundancy_percent = 40;
        // Optional clock injection for retry tests. The callback must be deferred.
        std::function<void(std::chrono::seconds, std::function<void()>)>
            defer_retry = {};
    };
    UpdatesRecord();
    explicit UpdatesRecord(Options options);
    ~UpdatesRecord();
    UpdatesRecord(const UpdatesRecord&) = delete;
    UpdatesRecord&
    operator=(const UpdatesRecord&) = delete;
    void
    Grow(size_t rows);
    // The caller protects reads and has completely applied the affected
    // fields through safe_ts. Never advances the read admission floor itself.
    void
    GC(Timestamp safe_ts);
    // Register the complete sealed read schema and replay deferred fields.
    void
    ApplyPending(std::shared_ptr<const Schema> schema);
    // Offsets must be distinct within a call and may arrive in any order.
    void
    Apply(const Schema& schema,
          size_t row_count,
          const std::vector<int64_t>& offsets,
          Timestamp timestamp,
          const std::vector<UpdateAssignment>& assignments,
          const std::function<void()>& before_publish = {});
    std::optional<UpdateValue>
    Lookup(FieldId field, int64_t offset, Timestamp timestamp) const;

    struct Patch {
        size_t position;
        UpdateValue value;
    };
    struct ReadStats {
        size_t scanned_entries = 0;
        size_t selected_offsets = 0;
        size_t dictionary_probes = 0;
        bool used_visited = false;
    };

    bool
    TryCorrectInt64Range(FieldId field,
                         Timestamp timestamp,
                         int64_t lower,
                         bool lower_inclusive,
                         int64_t upper,
                         bool upper_inclusive,
                         TargetBitmap& matches,
                         TargetBitmap& validity,
                         ReadStats* stats = nullptr) const;

    bool
    TryCorrectInt64Set(FieldId field,
                       Timestamp timestamp,
                       std::span<const int64_t> values,
                       bool negate,
                       TargetBitmap& matches,
                       TargetBitmap& validity) const;

    struct SortedStats {
        uint64_t sorted_candidates{}, raw_entries{}, corrected_queries{};
        // prefix_entries counts sealed versions, index_entries counts local winners.
        uint64_t prefix_entries{}, tail_entries{}, pending_builds{}, builds{},
            build_failures{};
        uint64_t sort_nanos{}, owned_bytes{}, mask_bytes{};
        uint64_t parts{}, build_nanos{}, mapped_bytes{}, shared_bytes{},
            index_entries{};
    };
    SortedStats
    SortedStatistics() const;

    struct ReadDiagnostics {
        size_t history_scans;
        size_t scanned_entries;
        size_t history_selected;
        size_t overlay_batches;
        size_t dictionary_probes;
    };
    ReadDiagnostics
    Diagnostics() const;

    // Positions are physical rows here, and batch positions in ReadRangeUpdates.
    ReadStats
    VisitUpdates(
        FieldId field,
        Timestamp timestamp,
        const std::function<void(int64_t, const UpdateValue&)>& visit) const;
    std::vector<Patch>
    ReadRangeUpdates(FieldId field,
                     Timestamp timestamp,
                     int64_t start,
                     size_t count,
                     const int32_t* offsets,
                     const TargetBitmapView& candidates,
                     size_t mask_start = 0,
                     ReadStats* stats = nullptr) const;

    std::vector<Patch>
    Gather(FieldId field,
           Timestamp timestamp,
           const int64_t* offsets,
           size_t count) const;

    struct StoreStats {
        uint64_t fields{};
        uint64_t versions{};
        uint64_t distinct_field_offsets{};
        // Immutable record columns and unsealed batches. Excludes expression IDs and coverage.
        // Excludes allocator headers and variable-length value payloads.
        uint64_t entry_and_membership_bytes{};
    };
    StoreStats
    StoreStatistics() const;

    bool
    HasUpdates(FieldId field) const;

    struct FieldStats {
        size_t entries = 0;
        size_t distinct_offsets = 0;
        size_t membership_size = 0;
    };
    FieldStats
    Stats(FieldId field) const;

 private:
    bool
    CorrectInt64(FieldId field,
                 Timestamp timestamp,
                 const update_detail::Int64Predicate& predicate,
                 TargetBitmap& matches,
                 TargetBitmap& validity,
                 ReadStats* stats) const;
    template <typename Offset>
    std::vector<Patch>
    ReadBatch(FieldId field,
              Timestamp timestamp,
              int64_t start,
              size_t count,
              const Offset* offsets,
              const TargetBitmapView& candidates,
              size_t mask_start,
              ReadStats* stats) const;
    struct Impl;
    std::shared_ptr<Impl> impl_;
};

}  // namespace milvus::segcore
