// Licensed to the LF AI & Data foundation under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file to you under
// the Apache License, Version 2.0 (the "License"); you may not use this file
// except in compliance with the License. You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

#pragma once

#include <algorithm>
#include <cstdint>
#include <string_view>
#include <utility>

#include "common/EasyAssert.h"
#include "common/OpContext.h"
#include "common/Types_fwd.h"
#include "exec/ExplainRecorder.h"
#include "exec/expression/IndexPathSelection.h"
#include "index/contracts/query/IScalarValueReader.h"
#include "segcore/SegmentInterface.h"

namespace milvus::exec {

// One expression-local value source. Resolving a sealed lazy index may read
// artifact metadata; the selected entry then creates a reader. Without a reader,
// the caller scans raw column data.
class ValueLookupSource final {
 public:
    ValueLookupSource() = default;

    ValueLookupSource(const segcore::SegmentInternalInterface* segment,
                      OpContext* op_ctx,
                      FieldId field_id,
                      DataType data_type,
                      int64_t active_count,
                      const segcore::SegmentReadSnapshot* snapshot = nullptr) {
        if (segment->PreferRawColumnForValueLookup(
                field_id, data_type, snapshot)) {
            return;
        }
        const auto capabilities =
            snapshot ? snapshot->ResolveIndexCapability(op_ctx, field_id)
                     : segment->ResolveIndexCapability(op_ctx, field_id);
        const auto decision =
            DetermineExecPath({.field_id = field_id,
                               .reader = RequiredReader::ValueLookup,
                               .value_type = data_type},
                              capabilities);
        if (decision.candidates.empty()) {
            fallback_reason_ = decision.fallback_reason;
            if (fallback_reason_ == DeclineReason::NoIndexOnField) {
                const auto registrations =
                    snapshot ? snapshot->IndexRegistrations(field_id)
                             : segment->IndexRegistrations(field_id);
                bool has_user_index = false;
                if (!registrations.empty()) {
                    for (const auto& reg : registrations) {
                        if (reg.pk_index_type !=
                            segcore::PkIndexType::UNKNOWN) {
                            continue;
                        }
                        if (reg.kind == segcore::IndexKind::Scalar ||
                            reg.kind == segcore::IndexKind::Ngram ||
                            reg.kind == segcore::IndexKind::Text) {
                            has_user_index = true;
                            break;
                        }
                    }
                } else {
                    has_user_index = snapshot ? snapshot->HasIndex(field_id)
                                              : segment->HasIndex(field_id);
                }
                if (has_user_index) {
                    fallback_reason_ = DeclineReason::CapabilityMismatch;
                }
            }
            return;
        }

        for (const auto& candidate_key : decision.candidates) {
            const auto* entry = capabilities.Find(candidate_key);
            AssertInfo(
                entry != nullptr,
                "selected value index for field {} disappeared from metadata",
                field_id.get());
            const index::IIndexReaderBase* reader = nullptr;
            if (segment->type() == SegmentType::Growing) {
                growing_pin_ = segment->PinGrowingIndex(op_ctx, field_id);
                if (!growing_pin_) {
                    fallback_reason_ = DeclineReason::IndexUnusable;
                    return;
                }
                reader = &growing_pin_.Reader();
                covered_end_ =
                    std::min(active_count, growing_pin_.CoveredRowEnd());
            } else {
                index_reader_ =
                    snapshot
                        ? snapshot->CreateIndexReader(op_ctx, candidate_key)
                        : segment->CreateIndexReader(op_ctx, candidate_key);
                if (!index_reader_) {
                    fallback_reason_ = DeclineReason::IndexUnusable;
                    continue;
                }
                reader = index_reader_.get();
                covered_end_ = active_count;
            }
            AssertInfo(segcore::SameCaps(entry->caps, reader->Caps()),
                       "value index metadata for field {} does not match "
                       "reader capabilities",
                       field_id.get());
            ValidateReader(field_id, data_type, reader);
            entry_ = *entry;
            if (active_count > 0 && covered_end_ <= 0) {
                fallback_reason_ = DeclineReason::IndexUnusable;
            }
            reader_ = reader;
            return;
        }
    }

    ValueLookupSource(const ValueLookupSource&) = delete;
    ValueLookupSource&
    operator=(const ValueLookupSource&) = delete;
    ValueLookupSource(ValueLookupSource&& other) noexcept
        : index_reader_(std::move(other.index_reader_)),
          growing_pin_(std::move(other.growing_pin_)),
          entry_(std::move(other.entry_)),
          fallback_reason_(
              std::exchange(other.fallback_reason_, DeclineReason::None)),
          reader_(std::exchange(other.reader_, nullptr)),
          covered_end_(std::exchange(other.covered_end_, 0)) {
    }
    ValueLookupSource&
    operator=(ValueLookupSource&& other) noexcept {
        if (this == &other) {
            return *this;
        }
        reader_ = nullptr;
        covered_end_ = 0;
        index_reader_ = std::move(other.index_reader_);
        growing_pin_ = std::move(other.growing_pin_);
        entry_ = std::move(other.entry_);
        fallback_reason_ =
            std::exchange(other.fallback_reason_, DeclineReason::None);
        reader_ = std::exchange(other.reader_, nullptr);
        covered_end_ = std::exchange(other.covered_end_, 0);
        return *this;
    }

    bool
    HasReader() const {
        return reader_ != nullptr;
    }

    bool
    HasCoveredRows() const {
        return HasReader() && covered_end_ > 0;
    }

    const std::optional<segcore::IndexCapabilityEntry>&
    SelectedEntry() const {
        return entry_;
    }

    DeclineReason
    FallbackReason() const {
        return fallback_reason_;
    }

    IndexDecision
    ResolveExplainDecision(FieldId field_id) const {
        IndexDecision out;
        out.field_id = field_id;
        if (HasCoveredRows()) {
            out.used_index = true;
            if (entry_.has_value()) {
                if (auto id = entry_->key.identity.pre_built_id();
                    id.has_value()) {
                    out.index_id = *id;
                }
                out.family = entry_->family;
                out.nested = entry_->caps.nested;
                out.path = entry_->json_path;
            }
            return out;
        }
        out.decline_reason = fallback_reason_ != DeclineReason::None
                                 ? fallback_reason_
                                 : DeclineReason::NoIndexOnField;
        return out;
    }

    bool
    Covers(const int64_t* offsets, int64_t count) const {
        if (!HasReader()) {
            return false;
        }
        for (int64_t i = 0; i < count; ++i) {
            if (offsets[i] < 0 || offsets[i] >= covered_end_) {
                return false;
            }
        }
        return true;
    }

    template <typename T>
    const index::IScalarValueReader<T>*
    Reader() const {
        return dynamic_cast<const index::IScalarValueReader<T>*>(reader_);
    }

 private:
    void
    ValidateReader(FieldId field_id,
                   DataType data_type,
                   const index::IIndexReaderBase* reader) {
        const auto validate = [&]<typename T>() {
            auto* selected =
                dynamic_cast<const index::IScalarValueReader<T>*>(reader);
            AssertInfo(
                selected != nullptr,
                "value index for field {} does not expose lookup type {}",
                field_id.get(),
                data_type);
        };
        switch (data_type) {
            case DataType::BOOL:
                validate.template operator()<bool>();
                break;
            case DataType::INT8:
                validate.template operator()<int8_t>();
                break;
            case DataType::INT16:
                validate.template operator()<int16_t>();
                break;
            case DataType::INT32:
                validate.template operator()<int32_t>();
                break;
            case DataType::INT64:
            // #52689: TIMESTAMPTZ is stored and indexed as int64.
            case DataType::TIMESTAMPTZ:
                validate.template operator()<int64_t>();
                break;
            case DataType::FLOAT:
                validate.template operator()<float>();
                break;
            case DataType::DOUBLE:
                validate.template operator()<double>();
                break;
            case DataType::STRING:
            case DataType::VARCHAR:
            case DataType::TEXT:
                validate.template operator()<std::string_view>();
                break;
            default:
                ThrowInfo(UnexpectedError,
                          "unsupported value lookup data type {}",
                          data_type);
        }
    }

    // Borrowed interfaces are destroyed before their owning reader or snapshot.
    index::IIndexReaderBasePtr index_reader_;
    index::GrowingIndexSnapshotPin growing_pin_;
    std::optional<segcore::IndexCapabilityEntry> entry_;
    DeclineReason fallback_reason_{DeclineReason::None};
    const index::IIndexReaderBase* reader_{nullptr};
    int64_t covered_end_{0};
};

}  // namespace milvus::exec
