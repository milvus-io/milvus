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
#include <type_traits>

#include "common/Array.h"
#include "common/ArrayValue.h"
#include "common/Schema.h"
#include "exec/QueryContext.h"
#include "segcore/Utils.h"

namespace milvus::exec {
namespace {

constexpr int32_t kBatchElements = 32768;

template <typename Rows>
void
AppendElements(const Rows& row,
               const ElementRun& run,
               DataType type,
               ColumnVector& output,
               size_t& dst) {
    const auto length = [&] {
        if constexpr (std::is_same_v<Rows, ArrayView>) {
            return row.length();
        } else {
            return row.size();
        }
    }();
    AssertInfo(static_cast<size_t>(run.start) + run.count <=
                   static_cast<size_t>(length),
               "inconsistent sibling array length");
    auto append = [&]<typename T>() {
        for (int32_t j = run.start; j < run.start + run.count; ++j, ++dst) {
            bool valid;
            if constexpr (std::is_same_v<Rows, ArrayView>) {
                valid = row.is_element_valid(j);
            } else {
                valid = row.is_valid(j);
            }
            if (!valid) {
                output.nullAt(dst);
            } else {
                output.SetValueAt<T>(dst,
                                     row.template get_data_unchecked<T>(j));
            }
        }
    };
    switch (type) {
        case DataType::BOOL:
            return append.template operator()<bool>();
        case DataType::INT8:
            return append.template operator()<int8_t>();
        case DataType::INT16:
            return append.template operator()<int16_t>();
        case DataType::INT32:
            return append.template operator()<int32_t>();
        case DataType::INT64:
            return append.template operator()<int64_t>();
        case DataType::FLOAT:
            return append.template operator()<float>();
        case DataType::DOUBLE:
            return append.template operator()<double>();
        case DataType::VARCHAR:
        case DataType::STRING:
            return append.template operator()<std::string>();
        default:
            ThrowInfo(
                Unsupported, "unsupported aggregate element type {}", type);
    }
}

ColumnVectorPtr
ReadElements(QueryContext* ctx,
             const FieldMeta& field,
             const std::vector<ElementRun>& runs,
             size_t count) {
    const auto id = field.get_id();
    const auto type = field.get_element_type();
    auto result = std::make_shared<ColumnVector>(type, count);
    auto snap = ctx->get_read_snapshot();
    const auto* seg = ctx->get_segment();
    auto* op = ctx->get_op_context();
    const auto* col = snap ? snap->GetColumn(id) : nullptr;
    AssertInfo(!snap || col, "aggregate field {} is not loaded", id.get());
    size_t dst = 0;
    auto append_nulls = [&](const ElementRun& run) {
        for (int32_t j = 0; j < run.count; ++j) {
            result->nullAt(dst++);
        }
    };
    if (snap) {
        // Take borrows the ordered offsets. Consume each view before the
        // next access can release the current cell.
        std::vector<int64_t> parents;
        parents.reserve(runs.size());
        for (const auto& run : runs) {
            parents.push_back(run.row);
        }
        auto read = [&]<typename T>(TargetType target) {
            TakeOptions options;
            options.offsets = OffsetView::From(parents.data(), parents.size());
            options.target_type = target;
            auto take = col->Take(op, options);
            AssertInfo(
                take && take->Size() == static_cast<int64_t>(runs.size()),
                "incomplete StructArray projection");
            const auto items = take->Access<T>();
            for (size_t i = 0; i < runs.size(); ++i) {
                const auto item = items[i];
                if (item.is_valid) {
                    AppendElements(*item.value, runs[i], type, *result, dst);
                } else {
                    append_nulls(runs[i]);
                }
            }
        };
        if (field.is_native_list_array()) {
            read.template operator()<ArrayValueView>(
                TargetType::ArrayValueView);
        } else {
            read.template operator()<ArrayView>(TargetType::ArrayView);
        }
    } else {
        AssertInfo(seg->type() == SegmentType::Growing,
                   "sealed projection requires a read snapshot");
        for (size_t i = 0; i < runs.size();) {
            const int64_t first = runs[i].row;
            auto [chunk, pos] = seg->get_chunk_by_offset(id, first, op);
            auto size = seg->chunk_size(id, chunk, op);
            AssertInfo(pos >= 0 && pos < size,
                       "invalid aggregate chunk offset");
            auto end = std::min(first + size - pos, runs.back().row + 1);
            auto consume = [&](const auto* rows, ValidityView validity) {
                for (; i < runs.size() && runs[i].row < end; ++i) {
                    const auto& run = runs[i];
                    auto row = run.row - first;
                    if (validity && !validity[row]) {
                        append_nulls(run);
                    } else {
                        AppendElements(rows[row], run, type, *result, dst);
                    }
                }
            };
            if (field.is_native_list_array()) {
                auto span = std::make_pair(pos, end - first);
                auto pin = seg->chunk_view<ArrayValueView>(op, id, chunk, span);
                const auto& [rows, validity] = pin.get();
                AssertInfo(rows.size() == static_cast<size_t>(span.second),
                           "short ARRAY batch");
                consume(rows.data(), validity);
            } else {
                auto pin = seg->chunk_data<ArrayView>(op, id, chunk);
                auto data = pin.get();
                consume(data.data() + pos, data.validity().Subview(pos));
            }
        }
    }
    AssertInfo(dst == count, "aggregate projection size mismatch");
    return result;
}

}  // namespace

RowVectorPtr
PhyProjectNode::ProjectElements(const TargetBitmapView& mask) {
    const auto schema = query_context_->get_schema_snapshot();
    const auto id = *element_field_;
    auto offsets = query_context_->get_struct_element_offsets(id);
    AssertInfo(
        offsets != nullptr, "missing StructArray offsets for {}", id.get());
    const bool filtered = query_context_->bitset_is_element_level();
    const auto parent = GetStructNameForArrayField((*schema)[id]);
    AssertInfo(
        parent && (!filtered || query_context_->get_struct_name() == *parent),
        "aggregate and filter must use the same StructArray");
    const auto rows = query_context_->get_active_count();
    const auto bits =
        filtered ? query_context_->get_active_element_count() : rows;
    AssertInfo(rows >= 0 && rows <= offsets->GetRowCount() && bits >= 0 &&
                   mask.size() == static_cast<size_t>(bits),
               "invalid selection for StructArray projection");
    std::vector<ElementRun> runs;
    const auto count =
        cursor_.Next(*offsets, mask, filtered, rows, kBatchElements, runs, [&] {
            checkCancellation(query_context_);
        });
    is_finished_ = cursor_.row == rows;
    if (count == 0) {
        return nullptr;
    }

    std::vector<VectorPtr> columns;
    std::vector<int64_t> parents;
    for (auto fid : fields_to_project_) {
        const auto& field = (*schema)[fid];
        if (auto name = GetStructNameForArrayField(field)) {
            AssertInfo(name == parent, "cannot combine unrelated StructArrays");
            columns.push_back(ReadElements(query_context_, field, runs, count));
        } else {
            if (parents.empty()) {
                parents.reserve(count);
                for (const auto& run : runs) {
                    parents.insert(parents.end(), run.count, run.row);
                }
            }
            TargetBitmap valid(count);
            auto data =
                bulk_script_field_data(op_context_,
                                       fid,
                                       field.get_data_type(),
                                       parents.data(),
                                       count,
                                       segment_,
                                       valid,
                                       query_context_->get_read_snapshot());
            auto nulls = count - valid.count();
            columns.push_back(std::make_shared<ColumnVector>(
                std::move(data), std::move(valid), nulls));
        }
    }
    return std::make_shared<RowVector>(std::move(columns));
}

}  // namespace milvus::exec
