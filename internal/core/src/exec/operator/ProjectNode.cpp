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

#include "ProjectNode.h"

#include <algorithm>
#include <map>
#include <optional>
#include <string>
#include <unordered_map>
#include <utility>

#include "common/Consts.h"
#include "common/EasyAssert.h"
#include "common/FastMem.h"
#include "common/FieldData.h"
#include "common/Schema.h"
#include "common/Utils.h"
#include "exec/QueryContext.h"
#include "exec/expression/Utils.h"
#include "exec/operator/JsonSortKey.h"
#include "exec/operator/Operator.h"
#include "plan/PlanNode.h"
#include "segcore/InsertRecord.h"
#include "segcore/SegmentInterface.h"
#include "segcore/Utils.h"

namespace milvus {
namespace exec {
namespace {

struct SelectedOffsets {
    std::vector<int64_t> row_offsets;
    std::vector<int32_t> element_indices;
};

SelectedOffsets
SelectOffsets(const TargetBitmapView& raw_data_view,
              QueryContext* query_context,
              const segcore::SegmentInternalInterface* segment) {
    if (!query_context->bitset_is_element_level()) {
        auto result_pair =
            segment->find_first_n(segcore::Unlimited, raw_data_view);
        return {std::move(result_pair.first), {}};
    }

    auto struct_element_offsets = query_context->get_struct_element_offsets();
    AssertInfo(struct_element_offsets != nullptr,
               "element-level ProjectNode requires struct element offsets");

    auto [doc_offsets, element_indices_by_doc, _] =
        segment->find_first_n_element(segcore::Unlimited,
                                      raw_data_view,
                                      struct_element_offsets.get(),
                                      std::nullopt);

    size_t selected_count = 0;
    for (const auto& element_indices : element_indices_by_doc) {
        selected_count += element_indices.size();
    }

    SelectedOffsets selected;
    selected.row_offsets.reserve(selected_count);
    selected.element_indices.reserve(selected_count);

    for (size_t i = 0; i < doc_offsets.size(); i++) {
        for (auto element_index : element_indices_by_doc[i]) {
            selected.row_offsets.emplace_back(doc_offsets[i]);
            selected.element_indices.emplace_back(element_index);
        }
    }
    return selected;
}

ColumnVectorPtr
MakeInt64Column(const std::vector<int64_t>& values) {
    auto selected_count = values.size();
    FixedVector<int64_t> output(selected_count);
    milvus::fastmem::FastMemcpy(
        output.data(), values.data(), selected_count * sizeof(int64_t));
    auto field_data = std::make_shared<FieldData<int64_t>>(
        DataType::INT64, false, std::move(output));
    auto valid_map = TargetBitmap(selected_count, true);
    return std::make_shared<ColumnVector>(
        std::move(field_data), std::move(valid_map), 0);
}

ColumnVectorPtr
MakeElementIndexColumn(const std::vector<int32_t>& element_indices) {
    auto selected_count = element_indices.size();
    FixedVector<int64_t> output(selected_count);
    for (size_t i = 0; i < selected_count; i++) {
        output[i] = element_indices[i];
    }
    auto field_data = std::make_shared<FieldData<int64_t>>(
        DataType::INT64, false, std::move(output));
    auto valid_map = TargetBitmap(selected_count, true);
    return std::make_shared<ColumnVector>(
        std::move(field_data), std::move(valid_map), 0);
}

// Rows whose documents are held in memory at once while their keys are read.
constexpr size_t kJsonSortKeyBatchRows = 1024;

// Computes the JSON sort-key columns, keyed by column ID. Every selected row
// contributes a key, so the TopK behind this node sees all of them. Only the
// keys are kept: documents are read in batches and dropped, and each one is
// parsed once for all paths into its field.
std::unordered_map<int64_t, ColumnVectorPtr>
ProjectJsonSortKeys(const std::vector<plan::JsonSortKeyColumn>& columns,
                    const std::vector<int64_t>& offsets,
                    const segcore::SegmentInternalInterface* segment,
                    QueryContext* query_context) {
    std::unordered_map<int64_t, ColumnVectorPtr> result;
    if (columns.empty()) {
        return result;
    }

    std::map<int64_t, std::vector<const plan::JsonSortKeyColumn*>> by_field;
    for (const auto& column : columns) {
        by_field[column.json_field.get()].push_back(&column);
    }

    // The field may be newer than the segment. The read schema always has it,
    // and the read below returns its default value or NULL for old rows.
    const auto schema = query_context->get_read_schema();
    const auto rows = offsets.size();
    for (const auto& [json_field, field_columns] : by_field) {
        const auto field_id = FieldId(json_field);
        const auto& field_meta = schema->operator[](field_id);
        AssertInfo(field_meta.get_data_type() == DataType::JSON,
                   "ORDER BY path source field {} must be JSON, but is {}",
                   json_field,
                   field_meta.get_data_type());

        std::vector<std::string> pointers;
        std::vector<FixedVector<std::string>> keys;
        std::vector<TargetBitmap> valid;
        for (const auto* column : field_columns) {
            pointers.push_back(column->pointer);
            keys.emplace_back(rows);
            valid.emplace_back(rows, false);
        }
        JsonSortKeyReader reader(std::move(pointers));

        for (size_t begin = 0; begin < rows; begin += kJsonSortKeyBatchRows) {
            checkCancellation(query_context);
            const auto count = std::min(kJsonSortKeyBatchRows, rows - begin);
            const auto documents = segcore::BulkSubscriptWithSnapshot(
                segment,
                query_context->get_read_snapshot(),
                query_context->get_op_context(),
                field_id,
                field_meta,
                offsets.data() + begin,
                static_cast<int64_t>(count));
            const auto& data = documents->scalars().json_data().data();
            const auto& row_valid = GetFieldDataRowValidData(*documents);
            // A short read would silently turn rows into NULL keys.
            AssertInfo(static_cast<size_t>(data.size()) == count &&
                           (row_valid.empty() ||
                            static_cast<size_t>(row_valid.size()) == count),
                       "JSON field {} returned {} rows and {} validity values, "
                       "expected {}",
                       json_field,
                       data.size(),
                       row_valid.size(),
                       count);
            for (size_t i = 0; i < count; ++i) {
                if (!row_valid.empty() && !row_valid.Get(i)) {
                    continue;
                }
                reader.Read(data.Get(i), [&](size_t path, std::string&& key) {
                    keys[path][begin + i] = std::move(key);
                    valid[path][begin + i] = true;
                });
            }
        }

        for (size_t i = 0; i < field_columns.size(); ++i) {
            const auto null_count = rows - valid[i].count();
            FieldDataPtr field_data = std::make_shared<FieldData<std::string>>(
                DataType::VARCHAR, false, std::move(keys[i]));
            result.emplace(
                field_columns[i]->column_id.get(),
                std::make_shared<ColumnVector>(
                    std::move(field_data), std::move(valid[i]), null_count));
        }
    }
    return result;
}

}  // namespace

PhyProjectNode::PhyProjectNode(
    int32_t operator_id,
    milvus::exec::DriverContext* ctx,
    const std::shared_ptr<const plan::ProjectNode>& projectNode)
    : Operator(ctx,
               projectNode->output_type(),
               operator_id,
               projectNode->id(),
               "Project"),
      fields_to_project_(projectNode->FieldsToProject()),
      json_sort_keys_(projectNode->JsonSortKeys()),
      query_context_(nullptr),
      op_context_(nullptr) {
    auto exec_context = operator_context_->get_exec_context();
    query_context_ = exec_context->get_query_context();
    segment_ = query_context_->get_segment();
    op_context_ = query_context_->get_op_context();
    AssertInfo(op_context_, "op_context_ cannot be nullptr for ProjectNode");
    AssertInfo(segment_, "segment_ cannot be nullptr for ProjectNode");
}

void
PhyProjectNode::AddInput(milvus::RowVectorPtr& input) {
    input_ = std::move(input);
}

RowVectorPtr
PhyProjectNode::GetOutput() {
    if (is_finished_ || input_ == nullptr) {
        return nullptr;
    }
    auto col_input = GetColumnVector(input_);
    // raw data view
    TargetBitmapView raw_data_view(col_input->GetRawData(), col_input->size());

    // When no fields need to be projected (e.g., count(*) only), count valid
    // logical rows directly from the bitmap.  For element-level bitmaps this is
    // the matching element count. find_first deduplicates by PK in growing
    // segments (OffsetOrderedMap), which would undercount rows with duplicate
    // PKs.
    if (fields_to_project_.empty()) {
        auto valid_count =
            static_cast<int64_t>(col_input->size()) - raw_data_view.count();
        is_finished_ = true;
        if (valid_count == 0) {
            return nullptr;
        }
        auto row_vector = std::make_shared<RowVector>(std::vector<VectorPtr>{});
        row_vector->resize(valid_count);
        return row_vector;
    }

    auto selected = SelectOffsets(raw_data_view, query_context_, segment_);
    auto& selected_offsets = selected.row_offsets;
    auto& selected_element_indices = selected.element_indices;
    auto selected_count = selected_offsets.size();
    // When all rows are filtered out, return nullptr.
    // Driver requires GetOutput to return nullptr or a non-empty vector.
    if (selected_count == 0) {
        is_finished_ = true;
        return nullptr;
    }
    auto row_type = OutputType();
    auto json_sort_key_columns = ProjectJsonSortKeys(
        json_sort_keys_, selected_offsets, segment_, query_context_);
    std::vector<VectorPtr> column_vectors;
    column_vectors.reserve(fields_to_project_.size());
    for (int i = 0; i < fields_to_project_.size(); i++) {
        auto column_type = row_type->column_type(i);
        auto field_id = fields_to_project_.at(i);

        if (auto it = json_sort_key_columns.find(field_id.get());
            it != json_sort_key_columns.end()) {
            column_vectors.emplace_back(it->second);
            continue;
        }

        if (field_id == SegmentOffsetFieldID) {
            column_vectors.emplace_back(MakeInt64Column(selected_offsets));
            continue;
        }

        if (field_id == ElementIndexFieldID) {
            AssertInfo(selected_element_indices.size() == selected_count,
                       "element indices size ({}) must match selected row "
                       "count ({})",
                       selected_element_indices.size(),
                       selected_count);
            column_vectors.emplace_back(
                MakeElementIndexColumn(selected_element_indices));
            continue;
        }

        TargetBitmap valid_map(selected_count);
        auto field_data =
            bulk_script_field_data(op_context_,
                                   field_id,
                                   column_type,
                                   selected_offsets.data(),
                                   selected_count,
                                   segment_,
                                   valid_map,
                                   query_context_->get_read_snapshot());
        auto null_count = selected_count - valid_map.count();
        auto column_vector = std::make_shared<ColumnVector>(
            std::move(field_data), std::move(valid_map), null_count);
        column_vectors.emplace_back(std::move(column_vector));
    }
    is_finished_ = true;
    auto row_vector = std::make_shared<RowVector>(std::move(column_vectors));
    return row_vector;
}

};  // namespace exec
};  // namespace milvus
