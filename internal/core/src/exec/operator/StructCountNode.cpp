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

#include "StructCountNode.h"

#include <algorithm>
#include <deque>
#include <functional>
#include <memory>
#include <string>
#include <string_view>
#include <unordered_map>
#include <utility>
#include <vector>

#include "common/Array.h"
#include "common/FieldData.h"
#include "common/Schema.h"
#include "common/StructElementOffsets.h"
#include "exec/Driver.h"
#include "exec/QueryContext.h"
#include "exec/Task.h"
#include "exec/expression/Utils.h"
#include "mmap/ColumnInterface.h"
#include "segcore/SegcoreConfig.h"
#include "segcore/Utils.h"

namespace milvus::exec {
namespace {

void
CheckGroupCount(int64_t groups, int64_t limit) {
    if (groups > limit) {
        ThrowInfo(UnexpectedError,
                  "GROUP BY produced too many groups ({}). Add filters or "
                  "increase common.groupBy.maxGroups (current: {})",
                  groups,
                  limit);
    }
}

// Keep one owned copy of each label. Array views expire with the read batch.
class LabelCounts {
 public:
    explicit LabelCounts(int64_t limit) : limit_(limit) {
    }

    void
    Add(std::string_view label) {
        auto& recent = recent_[std::hash<std::string_view>{}(label) % kSlots];
        if (recent.key.data() && recent.key == label) {
            ++counts_[recent.index];
            return;
        }
        auto it = index_.find(label);
        if (it == index_.end()) {
            CheckGroupCount(static_cast<int64_t>(keys_.size()) + 1, limit_);
            keys_.emplace_back(label);
            it = index_.emplace(keys_.back(), counts_.size()).first;
            counts_.push_back(0);
        }
        recent = {it->first, it->second};
        ++counts_[it->second];
    }

    RowVectorPtr
    Finish() const {
        const auto n = keys_.size();
        if (n == 0) {
            return nullptr;
        }
        auto labels = std::make_shared<ColumnVector>(DataType::VARCHAR, n);
        auto values = std::make_shared<ColumnVector>(DataType::INT64, n);
        for (size_t i = 0; i < n; ++i) {
            labels->SetValueAt<std::string>(i, keys_[i]);
            values->SetValueAt<int64_t>(i, counts_[i]);
        }
        return std::make_shared<RowVector>(
            std::vector<VectorPtr>{labels, values});
    }

 private:
    struct Lookup {
        std::string_view key;
        size_t index;
    };
    // Repeated labels within this scan can bypass the hash table.
    static constexpr size_t kSlots = 2048;
    const int64_t limit_;
    std::unique_ptr<Lookup[]> recent_ = std::make_unique<Lookup[]>(kSlots);
    std::deque<std::string> keys_;
    std::unordered_map<std::string_view, size_t> index_;
    std::vector<int64_t> counts_;
};

class PhyStructCountNode final : public Operator {
 public:
    PhyStructCountNode(int32_t id,
                       DriverContext* ctx,
                       const plan::AggregationNode& agg,
                       std::shared_ptr<ColumnInterface> column,
                       std::shared_ptr<const IStructElementOffsets> offsets)
        : Operator(ctx, agg.output_type(), id, agg.id(), "StructCount"),
          column_(std::move(column)),
          offsets_(std::move(offsets)) {
    }

    void
    AddInput(RowVectorPtr& input) override {
        input_ = std::move(input);
    }
    bool
    NeedInput() const override {
        return !input_ && !finished_;
    }
    bool
    IsFinished() override {
        return finished_ || (no_more_input_ && !input_);
    }
    bool
    IsFilter() const override {
        return false;
    }
    BlockingReason
    IsBlocked(ContinueFuture*) override {
        return BlockingReason::kNotBlocked;
    }
    std::string
    ToString() const override {
        return "StructCount";
    }
    RowVectorPtr
    GetOutput() override;

 private:
    const std::shared_ptr<ColumnInterface> column_;
    const std::shared_ptr<const IStructElementOffsets> offsets_;
    bool finished_{false};
};

class StringArrayReader {
 public:
    StringArrayReader(QueryContext* ctx,
                      const ColumnInterface& column,
                      const IStructElementOffsets& offsets)
        : ctx_(ctx), column_(column), offsets_(offsets) {
    }

    template <typename Visit>
    void
    Scan(int64_t end, const TargetBitmapView& excluded, Visit&& visit) const {
        int64_t first = 0;
        auto cursor = column_.Scan(
            ctx_->get_op_context(),
            ScanOptions::ForData(
                first, TargetType::ArrayView, ScanPinPolicy::CursorOwned));
        AssertInfo(cursor, "missing StructArray scan cursor");
        ScanBatch batch;
        while (first < end) {
            checkCancellation(ctx_);
            auto size = std::min(kBatchSize, end - first);
            bool read =
                cursor->Next(size, ScanReadMode::DataAndValidity, &batch);
            AssertInfo(read && batch.size > 0 && batch.size <= size &&
                           batch.row_id_start == first && !batch.data_skipped,
                       "invalid StructArray batch at row {}",
                       first);
            const auto* arrays = batch.values.data_as<ArrayView>();
            for (int64_t i = 0; i < batch.size; ++i) {
                auto row = first + i;
                auto valid = (!batch.validity || batch.validity[i]) &&
                             offsets_.IsRowValid(row);
                if (valid && !excluded[row]) {
                    visit(row, arrays[i]);
                }
            }
            first += batch.size;
        }
    }

    template <typename Visit>
    void
    TakeSelected(int64_t end,
                 const TargetBitmapView& excluded,
                 Visit&& visit) const {
        int64_t first = 0;
        std::vector<int64_t> hits;
        hits.reserve(kBatchSize);
        while (first < end) {
            checkCancellation(ctx_);
            hits.clear();
            auto last = std::min(first + kBatchSize, end);
            for (; first < last; ++first) {
                if (!excluded[first] && offsets_.IsRowValid(first)) {
                    hits.push_back(first);
                }
            }
            if (hits.empty()) {
                continue;
            }
            auto result = column_.Take(
                ctx_->get_op_context(),
                TakeOptions{OffsetView::From(hits.data(), hits.size()),
                            TargetType::ArrayView,
                            nullptr});
            AssertInfo(
                result && result->Size() == static_cast<int64_t>(hits.size()),
                "invalid StructArray take result");
            TakeBatch batch;
            size_t pos = 0;
            while (result->NextBatch(&batch)) {
                AssertInfo(
                    batch.size > 0 &&
                        batch.size <= static_cast<int64_t>(hits.size() - pos) &&
                        !batch.data_skipped,
                    "invalid StructArray take batch");
                const auto* arrays = batch.values.data_as<ArrayView>();
                for (int64_t i = 0; i < batch.size; ++i) {
                    if (!batch.validity || batch.validity[i]) {
                        visit(hits[pos + i], arrays[i]);
                    }
                }
                pos += batch.size;
            }
            AssertInfo(pos == hits.size(), "incomplete StructArray take");
        }
    }

    void
    Validate(int64_t row, const ArrayView& values) const {
        const auto [start, end] = offsets_.ElementIDRangeOfRow(row);
        AssertInfo(end - start == values.length(),
                   "StructArray length mismatch at row {}",
                   row);
    }

 private:
    static constexpr int64_t kBatchSize = 2048;
    QueryContext* ctx_;
    const ColumnInterface& column_;
    const IStructElementOffsets& offsets_;
};

RowVectorPtr
PhyStructCountNode::GetOutput() {
    if (finished_ || !input_) {
        return nullptr;
    }
    finished_ = true;
    auto* ctx = operator_context_->get_exec_context()->get_query_context();
    checkCancellation(ctx);
    const int64_t rows = ctx->get_active_count();
    auto input = GetColumnVector(input_);
    AssertInfo(!ctx->bitset_is_element_level() && input->size() == rows,
               "expected parent selection in StructCount");
    TargetBitmapView excluded(input->GetRawData(), input->size());
    const int64_t selected = rows - excluded.count();
    if (!selected) {
        return nullptr;
    }
    const auto limit =
        segcore::SegcoreConfig::default_config().get_max_group_by_groups();
    StringArrayReader reader(ctx, *column_, *offsets_);
    LabelCounts counts(limit);
    auto count = [&](int64_t row, const ArrayView& array) {
        reader.Validate(row, array);
        for (int32_t i = 0; i < array.length(); ++i) {
            counts.Add(array.get_data_unchecked<std::string_view>(i));
        }
    };
    if (selected * 4 <= rows) {
        reader.TakeSelected(rows, excluded, count);
    } else {
        reader.Scan(rows, excluded, count);
    }
    return counts.Finish();
}

}  // namespace

std::shared_ptr<Operator>
TryFuseStructCount(int32_t id,
                   DriverContext* ctx,
                   const plan::ProjectNode& project,
                   const std::shared_ptr<const plan::PlanNode>& next) {
    // Only an element projection has both a scalar VARCHAR output and
    // an ARRAY storage field. Element filters insert a node after MVCC.
    auto agg = std::dynamic_pointer_cast<const plan::AggregationNode>(next);
    if (!agg || agg->sources().size() != 1 ||
        agg->sources().front().get() != &project ||
        agg->GroupingKeys().size() != 1 || agg->aggregates().size() != 1 ||
        project.FieldsToProject().size() != 1 ||
        project.output_type()->column_count() != 1 ||
        project.output_type()->column_type(0) != DataType::VARCHAR ||
        project.sources().size() != 1 ||
        !std::dynamic_pointer_cast<const plan::MvccNode>(
            project.sources().front())) {
        return nullptr;
    }
    const auto& call = agg->aggregates().front().call_;
    if (!call || call->fun_name() != "count" || !call->inputs().empty()) {
        return nullptr;
    }
    const auto& query = ctx->task_->query_context();
    if (!query || query->bitset_is_element_level() ||
        !query->get_read_snapshot() || !query->get_segment() ||
        query->get_segment()->type() != SegmentType::Sealed) {
        return nullptr;
    }
    const auto field_id = project.FieldsToProject().front();
    auto schema = query->get_schema_snapshot();
    if (!schema || !schema->has_field(field_id)) {
        return nullptr;
    }
    const auto& field = (*schema)[field_id];
    if (field.get_data_type() != DataType::ARRAY ||
        field.is_native_list_array() || field.is_nullable() ||
        field.get_element_type() != DataType::VARCHAR ||
        !GetStructNameForArrayField(field).has_value() ||
        !agg->GroupingKeys().front()->is_input_column() ||
        agg->GroupingKeys().front()->name() != schema->GetFieldName(field_id) ||
        agg->GroupingKeys().front()->type() != DataType::VARCHAR ||
        agg->aggregates().front().resultType_ != DataType::INT64) {
        return nullptr;
    }
    const auto rows = query->get_active_count();
    const auto& snapshot = query->get_read_snapshot();
    auto column = snapshot->GetDataScanResources(field_id).first;
    auto offsets = snapshot->GetStructElementOffsets(field_id);
    if (!column || !offsets || rows <= 0 || rows > offsets->GetRowCount() ||
        !column->CoversRowPrefix(query->get_op_context(), rows)) {
        return nullptr;
    }
    return std::make_shared<PhyStructCountNode>(
        id, ctx, *agg, std::move(column), std::move(offsets));
}
}  // namespace milvus::exec
