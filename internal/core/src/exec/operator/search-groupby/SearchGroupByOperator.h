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
#include "segcore/SegmentGrowingImpl.h"
#include "segcore/SegmentInterface.h"
#include "segcore/SegmentSealed.h"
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

template <typename T>
class DataGetter {
 public:
    virtual ~DataGetter() = default;

    virtual std::optional<T>
    Get(int64_t idx) const = 0;

    // The index reader Get() reads keys from, or nullptr when they come from
    // raw data. Strict group membership classifies rows with this reader, so
    // both phases read one source.
    virtual const index::IIndexReaderBase*
    IndexReader() const {
        return nullptr;
    }

 protected:
    std::optional<std::string> json_path_;
    bool specific_json_type_ = false;
    bool strict_cast_ = false;
};

template <typename OutputType, typename InnerRawType = OutputType>
class GrowingDataGetter : public DataGetter<OutputType> {
 public:
    GrowingDataGetter(milvus::OpContext* op_ctx,
                      const segcore::SegmentGrowingImpl& segment,
                      FieldId fieldId,
                      std::optional<std::string> json_path,
                      std::optional<DataType> json_type,
                      bool strict_cast) {
        column_ = segment.GetColumn(fieldId);
        AssertInfo(
            column_, "growing group-by field {} has no data", fieldId.get());
        getter_.emplace(column_->OpenGetter<ReadType>(op_ctx));
        this->json_path_ = json_path;
        this->specific_json_type_ = json_type.has_value();
        this->strict_cast_ = strict_cast;
    }

    std::optional<OutputType>
    Get(int64_t idx) const {
        if constexpr (std::is_same_v<InnerRawType, milvus::Json>) {
            auto row = getter_->Get(idx);
            if (!row)
                return std::nullopt;
            const auto& json_val = *row;
            JSON_TYPE_CASES(OutputType)
            JSON_STRING_CASE(OutputType)
            return std::nullopt;
        } else {
            return getter_->GetOwn(idx);
        }
    }

 private:
    using ReadType =
        std::conditional_t<std::is_same_v<InnerRawType, std::string>,
                           std::string_view,
                           InnerRawType>;
    std::shared_ptr<ColumnInterface> column_;
    mutable std::optional<ColumnInterface::Getter<ReadType>> getter_;
};

template <typename OutputType, typename InnerRawType = OutputType>
class SealedDataGetter : public DataGetter<OutputType> {
 private:
    using IndexValueType =
        std::conditional_t<std::is_same_v<OutputType, std::string>,
                           std::string_view,
                           OutputType>;

    milvus::OpContext* op_ctx_;
    const segcore::SegmentSealed& segment_;
    const segcore::SegmentReadSnapshot* snapshot_{nullptr};
    const FieldId field_id_;
    using ReadType =
        std::conditional_t<std::is_same_v<InnerRawType, std::string>,
                           std::string_view,
                           InnerRawType>;
    std::shared_ptr<ColumnInterface> column_owner_;
    mutable std::optional<ColumnInterface::Getter<ReadType>> getter_;

    // Keep the request reader alive longer than its resolved JSON view.
    // The typed value interface borrows from the reader or that view.
    index::IIndexReaderBasePtr index_reader_;
    index::JsonResolvedReader json_view_;
    const index::IScalarValueReader<IndexValueType>* value_reader_{nullptr};
    std::unique_ptr<index::JsonKeyStats::ShreddingReader> shredding_reader_;

 public:
    SealedDataGetter(milvus::OpContext* op_ctx,
                     const segcore::SegmentSealed& segment,
                     FieldId field_id,
                     std::optional<std::string> json_path,
                     std::optional<DataType> json_type,
                     bool strict_cast,
                     const segcore::SegmentReadSnapshot* snapshot = nullptr,
                     bool use_json_stats = true)
        : op_ctx_(op_ctx),
          segment_(segment),
          snapshot_(snapshot),
          field_id_(field_id) {
        // An index that serves the values goes first: HasFieldData() also
        // reports a column registered only for lazy load, and reading that
        // column would fetch all of it on the first Get. The request snapshot
        // decides and supplies the reader. Callers without one read per call,
        // so the reader comes from the state captured for this call; readers
        // keep their index alive on their own.
        if constexpr (!std::is_same_v<InnerRawType, milvus::Json>) {
            if (snapshot_ != nullptr) {
                index_reader_ =
                    snapshot_->CreateScalarValueReader(op_ctx_, field_id_);
            } else if (auto state = segment_.CaptureReadSnapshot()) {
                index_reader_ =
                    state->CreateScalarValueReader(op_ctx_, field_id_);
            }
            if (index_reader_ != nullptr) {
                value_reader_ = dynamic_cast<
                    const index::IScalarValueReader<IndexValueType>*>(
                    index_reader_.get());
                AssertInfo(value_reader_ != nullptr,
                           "index value reader of group-by field {} does not "
                           "match the group key type",
                           field_id_.get());
            }
        }
        if (value_reader_ == nullptr) {
            if (snapshot_ != nullptr ? snapshot_->HasFieldData(field_id_)
                                     : segment_.HasFieldData(field_id_)) {
                if (!snapshot_) {
                    column_owner_ = segment_.GetColumn(field_id_);
                }
                const auto* column = snapshot_ ? snapshot_->GetColumn(field_id_)
                                               : column_owner_.get();
                AssertInfo(column,
                           "group-by field {} has no loaded column",
                           field_id_.get());
                using Policy = ColumnInterface::GetterPinPolicy;
                // Legacy Raw scalar Get copied one value under a temporary pin;
                // string/JSON and decoded Vortex files are reused across candidates.
                const auto policy =
                    std::is_arithmetic_v<ReadType> &&
                            column->GetLocalFormat() ==
                                ColumnInterface::LocalFormat::Raw
                        ? Policy::Transient
                        : Policy::Cache;
                getter_.emplace(column->OpenGetter<ReadType>(op_ctx_, policy));
            } else if (!InitValueReader(json_path, json_type, strict_cast)) {
                // Without a column, any index with a value reader is the last
                // resort; this lookup still resolves against the live segment.
                ThrowInfo(UnexpectedError,
                          "The segment:{} used to init data getter has no "
                          "effective data source, neither index or data",
                          segment_.get_segment_id());
            }
        }
        this->json_path_ = json_path;
        this->specific_json_type_ = json_type.has_value();
        this->strict_cast_ = strict_cast;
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
            if (use_json_stats && getter_ && json_path.has_value() &&
                json_type.has_value() &&
                index::JsonKeyStats::IsShreddingReaderSupported(
                    json_path.value(), type)) {
                auto stats = segment_.GetJsonStats(op_ctx_, field_id_);
                if (stats != nullptr) {
                    shredding_reader_ = stats->CreateShreddingReader(
                        json_path.value(),
                        type,
                        snapshot_ ? snapshot_->get_row_count()
                                  : segment_.get_row_count(),
                        op_ctx_);
                }
            }
        }
    }

    std::optional<OutputType>
    Get(int64_t idx) const override {
        if constexpr (std::is_same_v<InnerRawType, milvus::Json>) {
            if (shredding_reader_) {
                auto value = shredding_reader_->Get(idx);
                if (value.has_value()) {
                    if constexpr (std::is_same_v<OutputType, std::string> ||
                                  std::is_same_v<OutputType, bool>) {
                        return std::get<OutputType>(std::move(value.value()));
                    } else {
                        return static_cast<OutputType>(
                            std::get<int64_t>(value.value()));
                    }
                }
                // Invalid typed rows include missing paths, other JSON types
                // and legacy empty strings. Raw parsing preserves strict_cast
                // and null semantics; real read failures are never swallowed.
            }
        }
        if (getter_) {
            if constexpr (std::is_same_v<InnerRawType, milvus::Json>) {
                auto row = getter_->Get(idx);
                if (!row) {
                    return std::nullopt;
                }
                const auto& json_val = *row;
                JSON_TYPE_CASES(OutputType)
                JSON_STRING_CASE(OutputType)
                return std::nullopt;
            } else {
                return getter_->GetOwn(idx);
            }
        } else {
            AssertInfo(value_reader_ != nullptr,
                       "indexed field {} has no typed value reader",
                       field_id_.get());
            // Lookup owns string bytes and returns nullopt for NULL rows, so
            // indexed and raw sources produce the same nullable group key.
            return value_reader_->Lookup(idx);
        }
    }

    const index::IIndexReaderBase*
    IndexReader() const override {
        if (value_reader_ == nullptr) {
            return nullptr;
        }
        return json_view_ ? json_view_.get() : index_reader_.get();
    }

 private:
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

template <typename OutputType, typename InnerRawType = OutputType>
static const std::shared_ptr<DataGetter<OutputType>>
GetDataGetter(milvus::OpContext* op_ctx,
              const segcore::SegmentInternalInterface& segment,
              FieldId fieldId,
              std::optional<std::string> json_path = std::nullopt,
              std::optional<DataType> json_type = std::nullopt,
              bool strict_cast = false,
              const segcore::SegmentReadSnapshot* snapshot = nullptr,
              bool use_json_stats = true) {
    if (json_path.has_value()) {
        auto json_path_tokens = milvus::parse_json_pointer(json_path.value());
        json_path = milvus::Json::pointer(json_path_tokens);
    }
    if (const auto* growing_segment =
            dynamic_cast<const segcore::SegmentGrowingImpl*>(&segment)) {
        return std::make_shared<GrowingDataGetter<OutputType, InnerRawType>>(
            op_ctx,
            *growing_segment,
            fieldId,
            json_path,
            json_type,
            strict_cast);
    } else if (const auto* sealed_segment =
                   dynamic_cast<const segcore::SegmentSealed*>(&segment)) {
        return std::make_shared<SealedDataGetter<OutputType, InnerRawType>>(
            op_ctx,
            *sealed_segment,
            fieldId,
            json_path,
            json_type,
            strict_cast,
            snapshot,
            use_json_stats);
    } else {
        ThrowInfo(UnexpectedError,
                  "The segment used to init data getter is neither growing or "
                  "sealed, wrong state");
    }
}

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

    bool
    IsGroupResEnough() {
        bool enough = false;
        if (strict_group_size_) {
            enough = static_cast<int>(group_map_.size()) == group_capacity_ &&
                     enough_group_count_ == group_capacity_;
        } else {
            enough = static_cast<int>(group_map_.size()) == group_capacity_;
        }
        return enough;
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

// Multi-field DataGetter that reads multiple fields and builds CompositeGroupKey
class MultiFieldDataGetter {
 public:
    MultiFieldDataGetter(
        milvus::OpContext* op_ctx,
        const segcore::SegmentInternalInterface& segment,
        const std::vector<FieldId>& field_ids,
        const std::optional<std::string>& json_path = std::nullopt,
        const std::optional<DataType>& json_type = std::nullopt,
        bool strict_cast = false,
        const segcore::SegmentReadSnapshot* snapshot = nullptr,
        bool use_json_stats = true);

    void
    GetInto(int64_t idx, CompositeGroupKey& out) const;

 private:
    std::vector<std::function<GroupByValueType(int64_t)>> getters_;
    size_t field_count_;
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
