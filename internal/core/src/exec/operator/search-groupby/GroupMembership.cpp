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

#include "exec/operator/search-groupby/GroupMembership.h"

#include <algorithm>
#include <memory>
#include <string_view>
#include <type_traits>
#include <unordered_map>

#include "index/contracts/query/IIndexReaderBase.h"
#include "index/contracts/query/INullReader.h"
#include "index/contracts/query/IScalarPredicateReader.h"
#include "mmap/ColumnInterface.h"
#include "segcore/SegmentInterface.h"
#include "segcore/Utils.h"

namespace milvus::exec {
namespace {

template <typename T>
using GroupKey = std::optional<T>;

bool
IsEligible(const TargetBitmap* base_filter, size_t offset) {
    return base_filter == nullptr || !(*base_filter)[offset];
}

template <typename T, typename Visitor>
bool
ScanRawField(milvus::OpContext* op_ctx,
             const segcore::SegmentInternalInterface& segment,
             FieldId field_id,
             size_t row_count,
             Visitor&& visitor,
             const segcore::SegmentReadSnapshot* snapshot = nullptr) {
    segcore::CheckCancellation(op_ctx,
                               segment.get_segment_id(),
                               field_id.get(),
                               "strict group membership");
    // Ask the state the scan reads from whether it holds the column.
    if (!(snapshot != nullptr ? snapshot->HasFieldData(field_id)
                              : segment.HasFieldData(field_id))) {
        return false;
    }
    if (row_count == 0) {
        return true;
    }
    const auto column = snapshot
                            ? snapshot->GetDataScanResources(field_id).first
                            : segment.GetColumn(field_id);
    if (!column || !column->CoversRowPrefix(op_ctx, row_count)) {
        return false;
    }

    using Value =
        std::conditional_t<std::is_same_v<T, std::string>, std::string_view, T>;
    // Retain each Cell across bounded batches, as the legacy Raw reader did.
    auto cursor =
        column->Scan(op_ctx,
                     ScanOptions::ForData(
                         0, TargetTypeOf<Value>(), ScanPinPolicy::CursorOwned));
    AssertInfo(cursor != nullptr,
               "group membership column does not support Scan");
    ScanBatch batch;
    int64_t offset = 0;
    while (offset < row_count) {
        segcore::CheckCancellation(op_ctx,
                                   segment.get_segment_id(),
                                   field_id.get(),
                                   "strict group membership");
        const auto count = std::min<int64_t>(1024, row_count - offset);
        const auto returned =
            cursor->Next(count, ScanReadMode::DataAndValidity, &batch);
        AssertInfo(returned && batch.size > 0 && batch.size <= count &&
                       batch.row_id_start == offset && !batch.values.empty(),
                   "invalid group membership Scan batch at row {}",
                   offset);
        const auto* values = batch.values.template data_as<Value>();
        for (int64_t i = 0; i < batch.size; ++i) {
            if (batch.validity && !batch.validity[i]) {
                visitor(offset + i, GroupKey<T>(std::nullopt));
            } else {
                visitor(offset + i, GroupKey<T>(T(values[i])));
            }
        }
        offset += batch.size;
    }
    return true;
}

// Membership from the index reader that served the phase-one group keys: one
// exact lookup per group, In for a value and IsNull for the NULL group.
// Returns nullopt when the reader cannot answer, so strict search keeps the
// original iterator instead of scanning a column registered only for lazy load.
template <typename T>
std::optional<std::vector<std::vector<int64_t>>>
BuildIndexedGroupOffsets(milvus::OpContext* op_ctx,
                         const segcore::SegmentInternalInterface& segment,
                         FieldId field_id,
                         const index::IIndexReaderBase& reader,
                         int64_t row_count,
                         const std::vector<GroupKey<T>>& groups,
                         const TargetBitmap* base_filter) {
    using Value =
        std::conditional_t<std::is_same_v<T, std::string>, std::string_view, T>;
    const auto* predicates =
        dynamic_cast<const index::IScalarPredicateReader<Value>*>(&reader);
    const auto* nulls = dynamic_cast<const index::INullReader*>(&reader);
    if (predicates == nullptr) {
        return std::nullopt;
    }
    std::vector<std::vector<int64_t>> offsets(groups.size());
    for (size_t i = 0; i < groups.size(); ++i) {
        segcore::CheckCancellation(op_ctx,
                                   segment.get_segment_id(),
                                   field_id.get(),
                                   "strict group membership");
        TargetBitmap hits;
        if (groups[i].has_value()) {
            const Value value(*groups[i]);
            hits = predicates->In(1, &value);
        } else if (nulls != nullptr) {
            hits = nulls->IsNull();
        } else {
            return std::nullopt;
        }
        if (hits.size() != static_cast<size_t>(row_count)) {
            return std::nullopt;
        }
        for (auto offset = hits.find_first(); offset.has_value();
             offset = hits.find_next(*offset)) {
            if (IsEligible(base_filter, *offset)) {
                offsets[i].push_back(static_cast<int64_t>(*offset));
            }
        }
    }
    return offsets;
}

}  // namespace

template <typename T>
std::optional<std::vector<std::vector<int64_t>>>
BuildGroupOffsets(milvus::OpContext* op_ctx,
                  const segcore::SegmentInternalInterface& segment,
                  FieldId field_id,
                  int64_t row_count,
                  const std::vector<GroupKey<T>>& groups,
                  const TargetBitmap* base_filter,
                  const index::IIndexReaderBase* key_index,
                  const segcore::SegmentReadSnapshot* snapshot) {
    if (row_count < 0 || (base_filter && base_filter->size() !=
                                             static_cast<size_t>(row_count))) {
        return std::nullopt;
    }
    std::unordered_map<GroupKey<T>, size_t> group_ids;
    for (size_t i = 0; i < groups.size(); ++i) {
        if (!group_ids.emplace(groups[i], i).second) {
            return std::nullopt;
        }
    }
    // Membership reads the reader that served the phase-one group keys. When
    // they came from an index, the column may be registered only for lazy
    // load, and scanning it would fetch all of it.
    if (key_index != nullptr) {
        return BuildIndexedGroupOffsets<T>(op_ctx,
                                           segment,
                                           field_id,
                                           *key_index,
                                           row_count,
                                           groups,
                                           base_filter);
    }
    std::vector<std::vector<int64_t>> offsets(groups.size());
    if (!ScanRawField<T>(
            op_ctx,
            segment,
            field_id,
            row_count,
            [&](size_t offset, const auto& group) {
                if (IsEligible(base_filter, offset)) {
                    auto it = group_ids.find(group);
                    if (it != group_ids.end()) {
                        offsets[it->second].push_back(offset);
                    }
                }
            },
            snapshot)) {
        return std::nullopt;
    }
    return offsets;
}

#define INSTANTIATE_GROUP_OFFSETS(T)                               \
    template std::optional<std::vector<std::vector<int64_t>>>      \
    BuildGroupOffsets<T>(milvus::OpContext*,                       \
                         const segcore::SegmentInternalInterface&, \
                         FieldId,                                  \
                         int64_t,                                  \
                         const std::vector<std::optional<T>>&,     \
                         const TargetBitmap*,                      \
                         const index::IIndexReaderBase*,           \
                         const segcore::SegmentReadSnapshot*);

INSTANTIATE_GROUP_OFFSETS(bool)
INSTANTIATE_GROUP_OFFSETS(int8_t)
INSTANTIATE_GROUP_OFFSETS(int16_t)
INSTANTIATE_GROUP_OFFSETS(int32_t)
INSTANTIATE_GROUP_OFFSETS(int64_t)
INSTANTIATE_GROUP_OFFSETS(std::string)
#undef INSTANTIATE_GROUP_OFFSETS

}  // namespace milvus::exec
