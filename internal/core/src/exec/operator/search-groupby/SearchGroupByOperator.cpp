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
#include "SearchGroupByOperator.h"

#include <algorithm>
#include <cstdint>
#include <utility>

#include "common/QueryInfo.h"
#include "common/QueryResult.h"
#include "query/Utils.h"

namespace milvus {

namespace exec {

namespace {

struct GroupedResult {
    int64_t row_offset;
    int32_t element_index;
    float distance;
    CompositeGroupKey group_key;
};

}  // namespace

MultiFieldGroupReader::MultiFieldGroupReader(
    milvus::OpContext* op_ctx,
    const segcore::SegmentInternalInterface& segment,
    const std::vector<FieldId>& field_ids,
    const std::optional<std::string>& json_path,
    const std::optional<DataType>& json_type,
    bool strict_cast,
    const segcore::SegmentReadSnapshot* snapshot,
    bool use_json_stats) {
    fields_.reserve(field_ids.size());

    for (const auto field_id : field_ids) {
        const auto data_type = segment.GetFieldDataType(field_id);
        const bool json = data_type == DataType::JSON;
        const auto bind = [&]<typename T, typename Source = T>() {
            auto reader = std::make_shared<GroupByFieldReader<T, Source>>(
                op_ctx,
                segment,
                field_id,
                json ? json_path : std::nullopt,
                json ? json_type : std::nullopt,
                strict_cast,
                snapshot,
                use_json_stats);
            fields_.emplace_back(
                [reader](const std::vector<int64_t>& offsets,
                         std::vector<CompositeGroupKey>& keys) {
                    auto values = reader->Read(offsets);
                    for (size_t i = 0; i < offsets.size(); ++i) {
                        keys[i].Add(std::move(values[i]));
                    }
                });
        };
        switch (data_type) {
            case DataType::INT8:
                bind.operator()<int8_t>();
                break;
            case DataType::INT16:
                bind.operator()<int16_t>();
                break;
            case DataType::INT32:
                bind.operator()<int32_t>();
                break;
            case DataType::INT64:
            case DataType::TIMESTAMPTZ:
                bind.operator()<int64_t>();
                break;
            case DataType::BOOL:
                bind.operator()<bool>();
                break;
            case DataType::VARCHAR:
                bind.operator()<std::string>();
                break;
            case DataType::JSON:
                switch (json_type.value_or(DataType::VARCHAR)) {
                    case DataType::BOOL:
                        bind.operator()<bool, Json>();
                        break;
                    case DataType::INT8:
                        bind.operator()<int8_t, Json>();
                        break;
                    case DataType::INT16:
                        bind.operator()<int16_t, Json>();
                        break;
                    case DataType::INT32:
                        bind.operator()<int32_t, Json>();
                        break;
                    case DataType::INT64:
                        bind.operator()<int64_t, Json>();
                        break;
                    case DataType::VARCHAR:
                        bind.operator()<std::string, Json>();
                        break;
                    default:
                        ThrowInfo(Unsupported,
                                  "unsupported json_type {} for JSON group by",
                                  json_type.value());
                }
                break;
            default:
                ThrowInfo(Unsupported,
                          "unsupported data type {} for group by operator",
                          data_type);
        }
    }
}

void
MultiFieldGroupReader::Read(const std::vector<int64_t>& offsets,
                            std::vector<CompositeGroupKey>& keys) const {
    keys.resize(offsets.size());
    for (auto& key : keys) {
        key.Clear();
        key.Reserve(fields_.size());
    }
    for (const auto& field : fields_) {
        field(offsets, keys);
    }
}

// Internal helper: iterate a single iterator and collect grouped results.
// All tunables (topk / group_size / strict_group_size / metric_type) are
// read from `search_info` — don't duplicate them as separate parameters.
static void
GroupIteratorResult(const std::shared_ptr<VectorIterator>& iterator,
                    const MultiFieldGroupReader& reader,
                    std::vector<CompositeGroupKey>& composite_group_by_values,
                    std::vector<int64_t>& offsets,
                    std::vector<float>& distances,
                    const SearchInfo& search_info,
                    std::vector<int32_t>* element_indices) {
    CompositeGroupByMap groupMap(search_info.topk_,
                                 search_info.group_size_,
                                 search_info.strict_group_size_,
                                 search_info.KeptGroupSize());

    auto is_element_id = search_info.element_level();
    AssertInfo(element_indices == nullptr || is_element_id,
               "element_indices output requires element-level search");

    // Preserve iterator order, including repeated rows from element hits.
    std::vector<GroupedResult> res;
    std::vector<int64_t> rows;
    std::vector<float> scores;
    std::vector<int32_t> elements;
    std::vector<CompositeGroupKey> keys;
    while (const auto limit = groupMap.NextBatchSize()) {
        rows.clear();
        scores.clear();
        elements.clear();
        while (rows.size() < limit && iterator->HasNext()) {
            const auto candidate = iterator->Next();
            AssertInfo(candidate.has_value(),
                       "group-by iterator returned no candidate after HasNext");
            if (is_element_id) {
                AssertInfo(search_info.struct_element_offsets_ != nullptr,
                           "Struct element offsets not available for "
                           "element-level search");
                const auto [row, element] =
                    search_info.struct_element_offsets_->ElementIDToRowID(
                        static_cast<int32_t>(candidate->first));
                rows.push_back(row);
                elements.push_back(element);
            } else {
                rows.push_back(candidate->first);
            }
            scores.push_back(candidate->second);
        }
        if (rows.empty()) {
            break;
        }
        reader.Read(rows, keys);
        for (size_t i = 0; i < rows.size(); ++i) {
            if (groupMap.Push(keys[i])) {
                res.push_back({rows[i],
                               is_element_id ? elements[i] : -1,
                               scores[i],
                               std::move(keys[i])});
            }
        }
    }

    // Sort based on distances and metrics
    auto customComparator = [&](const auto& lhs, const auto& rhs) {
        return milvus::query::dis_closer(
            lhs.distance, rhs.distance, search_info.metric_type_);
    };
    std::sort(res.begin(), res.end(), customComparator);

    for (auto iter = res.begin(); iter != res.end(); ++iter) {
        offsets.emplace_back(iter->row_offset);
        distances.emplace_back(iter->distance);
        if (element_indices != nullptr) {
            element_indices->emplace_back(iter->element_index);
        }
        composite_group_by_values.emplace_back(std::move(iter->group_key));
    }
}

void
SearchGroupBy(milvus::OpContext* op_ctx,
              const std::vector<std::shared_ptr<VectorIterator>>& iterators,
              const SearchInfo& search_info,
              std::vector<CompositeGroupKey>& composite_group_by_values,
              const segcore::SegmentInternalInterface& segment,
              std::vector<int64_t>& seg_offsets,
              std::vector<float>& distances,
              std::vector<size_t>& topk_per_nq_prefix_sum,
              std::vector<int32_t>* element_indices,
              SearchResult* search_result,
              const segcore::SegmentReadSnapshot* snapshot,
              bool use_json_stats) {
    if (TryStrictGroupFilteredSearch(op_ctx,
                                     iterators,
                                     search_info,
                                     segment,
                                     search_result,
                                     composite_group_by_values,
                                     seg_offsets,
                                     distances,
                                     topk_per_nq_prefix_sum,
                                     snapshot)) {
        return;
    }
    // Get field IDs for group by
    AssertInfo(!search_info.group_by_field_ids_.empty(),
               "group_by_field_ids must be set for group by search");
    const auto& field_ids = search_info.group_by_field_ids_;

    int max_total_size =
        search_info.topk_ * search_info.KeptGroupSize() * iterators.size();
    seg_offsets.reserve(max_total_size);
    distances.reserve(max_total_size);
    composite_group_by_values.reserve(max_total_size);
    if (element_indices != nullptr) {
        element_indices->reserve(max_total_size);
    }
    topk_per_nq_prefix_sum.reserve(iterators.size() + 1);

    const MultiFieldGroupReader reader(op_ctx,
                                       segment,
                                       field_ids,
                                       search_info.json_path_,
                                       search_info.json_type_,
                                       search_info.strict_cast_,
                                       snapshot,
                                       use_json_stats);

    topk_per_nq_prefix_sum.push_back(0);
    for (const auto& iterator : iterators) {
        GroupIteratorResult(iterator,
                            reader,
                            composite_group_by_values,
                            seg_offsets,
                            distances,
                            search_info,
                            element_indices);
        topk_per_nq_prefix_sum.push_back(seg_offsets.size());
    }
}

}  // namespace exec
}  // namespace milvus
