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

#include <simdjson.h>
#include <stdint.h>
#include <algorithm>
#include <cstddef>
#include <functional>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <type_traits>
#include <unordered_map>
#include <utility>
#include <vector>

#include "cachinglayer/CacheSlot.h"
#include "common/EasyAssert.h"
#include "common/Json.h"
#include "common/JsonCastType.h"
#include "common/JsonUtils.h"
#include "common/OpContext.h"
#include "common/QueryInfo.h"
#include "common/QueryResult.h"
#include "common/Types.h"
#include "common/protobuf_utils.h"
#include "exec/expression/IndexPathSelection.h"
#include "index/contracts/query/IJsonIndexReader.h"
#include "index/contracts/query/IScalarValueReader.h"
#include "knowhere/comp/index_param.h"
#include "mmap/ColumnInterface.h"
#include "segcore/SegmentInterface.h"
#include "segcore/json_stats/JsonKeyStats.h"
#include "simdjson/error.h"

namespace milvus {
namespace exec {

#define JSON_TYPE_CASE(OutputType, TargetType, JSON_INNER_TYPE, CastExpr)    \
    if constexpr (std::is_same_v<OutputType, TargetType>) {                  \
        auto result =                                                        \
            json_val.template at<JSON_INNER_TYPE>(this->json_path_.value()); \
        if (result.error() == simdjson::SUCCESS) {                           \
            return CastExpr;                                                 \
        }                                                                    \
        if (this->strict_cast_) {                                            \
            ThrowInfo(UnexpectedError,                                       \
                      "failed to cast json value to " #TargetType            \
                      ", wrong json data inner type");                       \
        }                                                                    \
        return std::nullopt;                                                 \
    }

#define JSON_STRING_CASE(OutputType)                                          \
    if constexpr (std::is_same_v<OutputType, std::string>) {                  \
        if (this->specific_json_type_) {                                      \
            auto str_result = json_val.template at<std::string_view>(         \
                this->json_path_.value());                                    \
            if (str_result.error() == simdjson::SUCCESS) {                    \
                return std::string(str_result.value());                       \
            }                                                                 \
            if (this->strict_cast_) {                                         \
                ThrowInfo(UnexpectedError,                                    \
                          "failed to cast json string to string, wrong json " \
                          "data inner type");                                 \
            }                                                                 \
            return std::nullopt;                                              \
        } else {                                                              \
            auto str_result =                                                 \
                json_val.at_string_any(this->json_path_.value());             \
            if (str_result.error() == simdjson::SUCCESS) {                    \
                return std::string(str_result.value());                       \
            }                                                                 \
            if (this->strict_cast_) {                                         \
                ThrowInfo(UnexpectedError,                                    \
                          "failed to cast json object node to string, wrong " \
                          "json data inner type");                            \
            }                                                                 \
            return std::nullopt;                                              \
        }                                                                     \
    }

#define JSON_TYPE_CASES(OutputType)                                           \
    JSON_TYPE_CASE(OutputType, bool, bool, static_cast<bool>(result.value())) \
    JSON_TYPE_CASE(                                                           \
        OutputType, int8_t, int64_t, static_cast<int8_t>(result.value()))     \
    JSON_TYPE_CASE(                                                           \
        OutputType, int16_t, int64_t, static_cast<int16_t>(result.value()))   \
    JSON_TYPE_CASE(                                                           \
        OutputType, int32_t, int64_t, static_cast<int32_t>(result.value()))   \
    JSON_TYPE_CASE(                                                           \
        OutputType, int64_t, int64_t, static_cast<int64_t>(result.value()))

// Limit simultaneous source pins and decoded values for sparse candidates.
inline constexpr size_t kGroupByBatchSize = 128;

template <typename OutputType, typename InnerRawType = OutputType>
class GroupByFieldReader {
 private:
    using IndexValueType =
        std::conditional_t<std::is_same_v<OutputType, std::string>,
                           std::string_view,
                           OutputType>;

    milvus::OpContext* op_ctx_;
    const segcore::SegmentInternalInterface& segment_;
    const FieldId field_id_;
    std::optional<std::string> json_path_;
    bool specific_json_type_;
    bool strict_cast_;
    std::shared_ptr<const ColumnInterface> column_owner_;
    const ColumnInterface* column_{nullptr};
    std::shared_ptr<const ColumnInterface> shredded_;

    // Keep the request reader alive longer than its resolved JSON view.
    // The typed value interface borrows from the reader or that view.
    index::IIndexReaderBasePtr index_reader_;
    index::JsonResolvedReader json_view_;
    const index::IScalarValueReader<IndexValueType>* value_reader_{nullptr};

 public:
    GroupByFieldReader(milvus::OpContext* op_ctx,
                       const segcore::SegmentInternalInterface& segment,
                       FieldId field_id,
                       std::optional<std::string> json_path = std::nullopt,
                       std::optional<DataType> json_type = std::nullopt,
                       bool strict_cast = false,
                       const segcore::SegmentReadSnapshot* snapshot = nullptr,
                       bool use_json_stats = true)
        : op_ctx_(op_ctx),
          segment_(segment),
          field_id_(field_id),
          json_path_(std::move(json_path)),
          specific_json_type_(json_type.has_value()),
          strict_cast_(strict_cast) {
        if (json_path_) {
            auto tokens = milvus::parse_json_pointer(*json_path_);
            json_path_ = milvus::Json::pointer(tokens);
        }
        const bool growing = segment_.type() == SegmentType::Growing;
        if (!growing && !segment_.HasFieldData(field_id_)) {
            if (!InitValueReader(json_path_, json_type, strict_cast_)) {
                ThrowInfo(UnexpectedError,
                          "group-by field {} has no value reader or column in "
                          "segment {}",
                          field_id_.get(),
                          segment_.get_segment_id());
            }
            return;
        }
        if (snapshot && !growing) {
            column_ = snapshot->GetColumn(field_id_);
        } else {
            column_owner_ = segment_.GetColumn(field_id_);
            column_ = column_owner_.get();
        }
        AssertInfo(
            column_, "group-by field {} has no loaded column", field_id_.get());
        if constexpr (std::is_same_v<InnerRawType, milvus::Json>) {
            constexpr auto type = std::is_same_v<OutputType, std::string>
                                      ? index::JSONType::STRING
                                  : std::is_same_v<OutputType, bool>
                                      ? index::JSONType::BOOL
                                  : std::is_same_v<OutputType, int8_t> ||
                                          std::is_same_v<OutputType, int16_t> ||
                                          std::is_same_v<OutputType, int32_t> ||
                                          std::is_same_v<OutputType, int64_t>
                                      ? index::JSONType::INT64
                                      : index::JSONType::UNKNOWN;
            // Honor the query switch and reject unsupported paths/types before
            // fetching stats, which could trigger deferred initialization.
            if (!growing && use_json_stats && json_path_.has_value() &&
                json_type.has_value() &&
                index::JsonKeyStats::IsShreddingPathSupported(*json_path_,
                                                              type)) {
                auto stats = segment_.GetJsonStats(op_ctx_, field_id_);
                if (stats != nullptr) {
                    shredded_ = stats->GetShreddingColumn(
                        *json_path_,
                        type,
                        snapshot ? snapshot->get_row_count()
                                 : segment_.get_row_count());
                }
            }
        }
    }

    // CurrentCell may release the previous pin on the next access. Copy
    // strings and parse JSON before moving to the next candidate.
    std::vector<std::optional<OutputType>>
    Read(const std::vector<int64_t>& offsets) const {
        std::vector<std::optional<OutputType>> keys(offsets.size());
        if (value_reader_) {
            value_reader_->Gather(
                offsets.data(),
                offsets.size(),
                [&](int64_t i, const IndexValueType* value, bool valid) {
                    if (valid) {
                        keys[i].emplace(*value);
                    }
                });
            return keys;
        }
        const auto take = [&](const ColumnInterface& column,
                              const std::vector<int64_t>& rows,
                              TargetType type) {
            auto result =
                column.Take(op_ctx_,
                            {OffsetView::From(rows.data(), rows.size()),
                             type,
                             nullptr,
                             TakePinPolicy::CurrentCell});
            AssertInfo(
                result && result->Size() == static_cast<int64_t>(rows.size()),
                "incomplete group-by Take for field {}",
                field_id_.get());
            return result;
        };
        if constexpr (std::is_same_v<InnerRawType, milvus::Json>) {
            std::vector<int64_t> missing;
            if (shredded_) {
                using Projected = std::conditional_t<
                    std::is_same_v<OutputType, std::string> ||
                        std::is_same_v<OutputType, bool>,
                    IndexValueType,
                    int64_t>;
                auto result =
                    take(*shredded_, offsets, TargetTypeOf<Projected>());
                const auto items = result->template Access<Projected>();
                for (size_t i = 0; i < offsets.size(); ++i) {
                    const auto item = items[i];
                    if (item.value) {
                        keys[i].emplace(static_cast<OutputType>(*item.value));
                    } else {
                        // Missing paths, type mismatches and legacy empty strings
                        // need raw JSON to preserve strict casts and null semantics.
                        missing.push_back(offsets[i]);
                    }
                }
                if (missing.empty()) {
                    return keys;
                }
            }
            auto result =
                take(*column_, shredded_ ? missing : offsets, TargetType::Json);
            const auto items = result->template Access<Json>();
            int64_t next = 0;
            for (auto& key : keys) {
                if (!key) {
                    const auto item = items[next++];
                    if (item.value) {
                        key = ParseJson(*item.value);
                    }
                }
            }
        } else {
            auto result =
                take(*column_, offsets, TargetTypeOf<IndexValueType>());
            const auto items = result->template Access<IndexValueType>();
            for (size_t i = 0; i < offsets.size(); ++i) {
                const auto item = items[i];
                if (item.value) {
                    keys[i].emplace(*item.value);
                }
            }
        }
        return keys;
    }

 private:
    std::optional<OutputType>
    ParseJson(const Json& json_val) const {
        JSON_TYPE_CASES(OutputType)
        JSON_STRING_CASE(OutputType)
        return std::nullopt;
    }

    bool
    InitValueReader(const std::optional<std::string>& json_path,
                    const std::optional<DataType>& json_type,
                    bool strict_cast) {
        constexpr bool is_json = std::is_same_v<InnerRawType, milvus::Json>;
        if constexpr (is_json) {
            // The index cannot reproduce at_string_any, strict cast failures,
            // or the original integer-vs-floating JSON number category from a
            // projected DOUBLE value. Those cases require raw JSON.
            if (!json_path.has_value() || !json_type.has_value() ||
                strict_cast ||
                (json_type.value() != DataType::BOOL &&
                 json_type.value() != DataType::VARCHAR)) {
                return false;
            }
        }

        auto value_type = segment_.GetFieldDataType(field_id_);
        if (value_type == DataType::TIMESTAMPTZ) {
            value_type = DataType::INT64;
        }
        ExprIndexRequirement requirement{
            .field_id = field_id_,
            .reader = RequiredReader::ValueLookup,
            .value_type = value_type,
        };
        if constexpr (is_json) {
            requirement.value_type = json_type.value();
            requirement.is_json_field = true;
            requirement.json_path = json_path.value();
        }

        const auto capabilities =
            segment_.ResolveIndexCapability(op_ctx_, field_id_);
        const auto decision = DetermineExecPath(requirement, capabilities);
        if (!decision.key.has_value()) {
            return false;
        }
        const auto* entry = capabilities.Find(*decision.key);
        AssertInfo(
            entry != nullptr,
            "selected group-by index for field {} is absent from metadata",
            field_id_.get());
        index_reader_ = segment_.CreateIndexReader(op_ctx_, *decision.key);
        if (!index_reader_) {
            return false;
        }
        AssertInfo(segcore::SameCaps(entry->caps, index_reader_->Caps()),
                   "group-by index metadata for field {} does not match reader "
                   "capabilities",
                   field_id_.get());

        const index::IIndexReaderBase* reader = index_reader_.get();
        if constexpr (is_json) {
            if (entry->caps.json_paths) {
                auto* json_reader =
                    dynamic_cast<const index::IJsonIndexReader*>(reader);
                AssertInfo(json_reader != nullptr,
                           "selected JSON group-by index has no path reader");
                json_view_ = json_reader->Resolve(requirement.json_path,
                                                  entry->json_cast_type);
                if (!json_view_) {
                    return false;
                }
                reader = json_view_.get();
            }
        }
        value_reader_ =
            dynamic_cast<const index::IScalarValueReader<IndexValueType>*>(
                reader);
        AssertInfo(value_reader_ != nullptr,
                   "selected group-by index for field {} has no value reader",
                   field_id_.get());
        return true;
    }
};

// GroupByMap for CompositeGroupKey
struct CompositeGroupByMap {
 private:
    std::unordered_map<CompositeGroupKey, int, CompositeGroupKeyHash>
        group_map_{};
    int group_capacity_{0};
    // Entities a strict search fills each group to.
    int group_size_{0};
    // Entities kept per group, at least group_size_.
    int kept_group_size_{0};
    int enough_group_count_{0};
    bool strict_group_size_{false};

 public:
    CompositeGroupByMap(int group_capacity,
                        int group_size,
                        bool strict_group_size = false,
                        int kept_group_size = 0)
        : group_capacity_(group_capacity),
          group_size_(group_size),
          kept_group_size_(std::max(group_size, kept_group_size)),
          strict_group_size_(strict_group_size) {
        if (group_capacity > 0) {
            group_map_.reserve(static_cast<size_t>(group_capacity));
        }
    }

    // A candidate can add at most one group or complete one strict group.
    // This bound keeps batch reads from advancing beyond the stopping point.
    size_t
    NextBatchSize() const {
        const size_t done =
            strict_group_size_ ? enough_group_count_ : group_map_.size();
        return std::min(kGroupByBatchSize,
                        static_cast<size_t>(group_capacity_) - done);
    }

    bool
    Push(const CompositeGroupKey& key) {
        auto [it, inserted] = group_map_.try_emplace(key, 0);
        if (inserted) {
            if (static_cast<int>(group_map_.size()) > group_capacity_) {
                group_map_.erase(it);
                return false;
            }
        }
        if (it->second >= kept_group_size_) {
            return false;
        }
        it->second += 1;
        if (it->second == group_size_) {
            enough_group_count_ += 1;
        }
        return true;
    }
};

// Read one field at a time so that only one column's Take pins are live.
class MultiFieldGroupReader {
 public:
    MultiFieldGroupReader(
        milvus::OpContext* op_ctx,
        const segcore::SegmentInternalInterface& segment,
        const std::vector<FieldId>& field_ids,
        const std::optional<std::string>& json_path = std::nullopt,
        const std::optional<DataType>& json_type = std::nullopt,
        bool strict_cast = false,
        const segcore::SegmentReadSnapshot* snapshot = nullptr,
        bool use_json_stats = true);

    void
    Read(const std::vector<int64_t>& offsets,
         std::vector<CompositeGroupKey>& keys) const;

 private:
    using ReadField = std::function<void(const std::vector<int64_t>&,
                                         std::vector<CompositeGroupKey>&)>;
    std::vector<ReadField> fields_;
};

// Unified group by interface - always emits CompositeGroupKey
void
SearchGroupBy(milvus::OpContext* op_ctx,
              const std::vector<std::shared_ptr<VectorIterator>>& iterators,
              const SearchInfo& searchInfo,
              std::vector<CompositeGroupKey>& composite_group_by_values,
              const segcore::SegmentInternalInterface& segment,
              std::vector<int64_t>& seg_offsets,
              std::vector<float>& distances,
              std::vector<size_t>& topk_per_nq_prefix_sum,
              std::vector<int32_t>* element_indices = nullptr,
              SearchResult* search_result = nullptr,
              const segcore::SegmentReadSnapshot* snapshot = nullptr,
              bool use_json_stats = true);

bool
TryStrictGroupFilteredSearch(
    milvus::OpContext* op_ctx,
    const std::vector<std::shared_ptr<VectorIterator>>& iterators,
    const SearchInfo& info,
    const segcore::SegmentInternalInterface& segment,
    SearchResult* result,
    std::vector<CompositeGroupKey>& groups,
    std::vector<int64_t>& offsets,
    std::vector<float>& distances,
    std::vector<size_t>& prefix,
    const segcore::SegmentReadSnapshot* snapshot = nullptr);

}  // namespace exec
}  // namespace milvus

#undef JSON_TYPE_CASE
#undef JSON_STRING_CASE
#undef JSON_TYPE_CASES
