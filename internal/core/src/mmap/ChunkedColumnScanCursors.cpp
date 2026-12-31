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

#include <algorithm>
#include <array>
#include <cstdint>
#include <memory>
#include <map>
#include <optional>
#include <utility>

#include "common/PrefetchContext.h"
#include "mmap/CellPrefetchWindow.h"
#include "mmap/ChunkedColumnFilter.h"
#include "mmap/ChunkedColumn.h"
#include "monitor/QueryMetrics.h"

namespace milvus {
namespace detail {

class PinnedScanInput final {
 public:
    PinnedScanInput(int64_t chunk_id, PinWrapper<Chunk*>&& chunk)
        : chunk_id_(chunk_id), chunk_(std::move(chunk)) {
    }

    Chunk*
    GetChunk(int64_t chunk_id) const {
        AssertInfo(chunk_id == chunk_id_,
                   "scan chunk {} is not pinned, current chunk {}",
                   chunk_id,
                   chunk_id_);
        return chunk_.get();
    }

 private:
    int64_t chunk_id_;
    PinWrapper<Chunk*> chunk_;
};

using StringViews = std::pair<std::vector<std::string_view>, ValidityView>;
using ArrayViews = std::pair<std::vector<ArrayView>, ValidityView>;
using ArrayValueViews = std::pair<std::vector<ArrayValueView>, ValidityView>;
using VectorArrayViews = std::pair<std::vector<VectorArrayView>, ValidityView>;

struct StringOwner {
    StringOwner(std::shared_ptr<PinnedScanInput> input, StringViews&& views)
        : input(std::move(input)), views(std::move(views)) {
    }

    std::shared_ptr<PinnedScanInput> input;
    StringViews views;
};

struct JsonOwner {
    JsonOwner(std::shared_ptr<PinnedScanInput> input, StringViews&& views)
        : input(std::move(input)), views(std::move(views)) {
        values.reserve(this->views.first.size());
        for (const auto& value : this->views.first) {
            values.emplace_back(value);
        }
    }

    std::shared_ptr<PinnedScanInput> input;
    StringViews views;
    std::vector<Json> values;
};

struct ArrayOwner {
    ArrayOwner(std::shared_ptr<PinnedScanInput> input, ArrayViews&& views)
        : input(std::move(input)), views(std::move(views)) {
    }

    std::shared_ptr<PinnedScanInput> input;
    ArrayViews views;
};

struct ArrayValueOwner {
    ArrayValueOwner(std::shared_ptr<PinnedScanInput> input,
                    ArrayValueViews&& views)
        : input(std::move(input)), views(std::move(views)) {
    }

    std::shared_ptr<PinnedScanInput> input;
    ArrayValueViews views;
};

struct VectorArrayOwner {
    VectorArrayOwner(std::shared_ptr<PinnedScanInput> input,
                     VectorArrayViews&& views)
        : input(std::move(input)), views(std::move(views)) {
    }

    std::shared_ptr<PinnedScanInput> input;
    VectorArrayViews views;
};

class RawScanCursor final : public ColumnInterface::ScanCursor {
 public:
    RawScanCursor(const RawColumnBase* column,
                  const RawColumnPlanner* planner,
                  milvus::OpContext* op_ctx,
                  const ScanOptions& options,
                  std::vector<int8_t> skip_decisions)
        : column_(column),
          planner_(planner),
          op_ctx_(op_ctx),
          target_type_(options.target_type),
          pin_policy_(options.pin_policy),
          filter_(options.filter),
          scan_pos_(options.start_offset),
          batch_skip_decisions_(std::move(skip_decisions)) {
        AssertInfo(column_ != nullptr, "raw scan column is null");
        AssertInfo(planner_ != nullptr, "raw scan planner is null");
        AssertInfo(scan_pos_ >= 0 && scan_pos_ <= planner_->NumRows(),
                   "data scan start {} out of rows {}",
                   scan_pos_,
                   planner_->NumRows());
        SetPhysicalPosition(scan_pos_);
        if (pin_policy_ == ColumnInterface::ScanPinPolicy::AllCells) {
            all_cell_pins_ = column_->GetAllChunks(op_ctx_);
        } else if (options.prefetch && options.prefetch_group != 0) {
            window_ = MakeCellPrefetchWindow(
                *column_,
                op_ctx_,
                options.prefetch_group,
                planner_->NumCells(),
                [this](int64_t id) { return CandidateCell(id); });
            if (window_)
                window_->Prime(current_chunk_id_);
        }
    }

    int64_t
    Position() const override {
        return scan_pos_;
    }

    void
    Seek(int64_t position) override {
        AssertInfo(position >= scan_pos_,
                   "raw scan cannot seek backward from {} to {}",
                   scan_pos_,
                   position);
        AssertInfo(position <= planner_->NumRows(),
                   "raw scan seek {} out of rows {}",
                   position,
                   planner_->NumRows());
        if (position == scan_pos_) {
            return;
        }
        SetPhysicalPosition(position);
        if (window_)
            window_->Seek(current_chunk_id_);
        if (cursor_input_ != nullptr && cursor_chunk_id_ != current_chunk_id_) {
            ReleaseCursorInput();
        }
    }

    bool
    Next(int64_t length,
         ColumnInterface::ScanReadMode read_mode,
         ColumnInterface::ScanBatch* out) override {
        AssertInfo(out != nullptr, "raw scan output batch is null");
        ResetOutput(out);
        AssertInfo(
            length >= 0, "raw scan length {} must be non-negative", length);
        if (length == 0 || scan_pos_ == planner_->NumRows()) {
            ReleaseCursorInput();
            return false;
        }
        length = std::min(length, planner_->NumRows() - scan_pos_);
        AssertInfo(read_mode != ColumnInterface::ScanReadMode::ValidityOnly ||
                       column_->IsNullable(),
                   "validity-only scan requested for non-nullable column");

        const auto chunk_id = current_chunk_id_;
        const auto chunk_rows = planner_->CellRows(chunk_id);
        const auto size =
            std::min<int64_t>(length, chunk_rows - current_chunk_offset_);
        AssertInfo(size > 0,
                   "raw scan made no progress in chunk {} at offset {}",
                   chunk_id,
                   current_chunk_offset_);

        out->row_id_start = scan_pos_;
        out->size = size;

        if (read_mode == ColumnInterface::ScanReadMode::ValidityOnly) {
            auto input = PinChunk(chunk_id);
            auto* chunk = input->GetChunk(chunk_id);
            FillValidityOnly(input, chunk, out);
            Advance(size);
            return true;
        }

        const auto preloaded_skip =
            filter_ != nullptr &&
            filter_->Source() ==
                ColumnFilter::MetricsSource::PreloadedStatistics;
        auto data_skipped = preloaded_skip && ShouldSkipCell(chunk_id);
        if (data_skipped &&
            (!column_->IsNullable() || !filter_->SkippedValidityRequired())) {
            // Next() invalidates the previous batch. A CursorOwned pin from
            // that batch must not survive merely because this Cell needs no
            // data pin of its own.
            ReleaseCursorInput();
            out->data_skipped = true;
            Advance(size);
            return true;
        }

        auto input = PinChunk(chunk_id);
        auto* chunk = input->GetChunk(chunk_id);
        if (!data_skipped && filter_ != nullptr &&
            filter_->Source() == ColumnFilter::MetricsSource::LoadedPayload) {
            data_skipped = ShouldSkipCell(chunk_id);
        }

        if (data_skipped) {
            out->data_skipped = true;
            if (column_->IsNullable()) {
                FillValidityOnly(input, chunk, out);
            }
            Advance(size);
            return true;
        }

        if (IsFixedWidthTargetType(target_type_)) {
            FillFixedWidth(input, chunk, out);
        } else {
            FillView(input, chunk, out);
        }

        Advance(size);
        return true;
    }

 private:
    static void
    ResetOutput(ColumnInterface::ScanBatch* out) {
        out->values = ColumnInterface::ValueView{};
        out->validity = {};
        out->row_ids.clear();
        out->owner.reset();
        out->row_id_start = 0;
        out->size = 0;
        out->data_skipped = false;
    }

    void
    SetPhysicalPosition(int64_t position) {
        scan_pos_ = position;
        if (position == planner_->NumRows()) {
            current_chunk_id_ = planner_->NumCells();
            current_chunk_offset_ = 0;
            return;
        }
        const auto location = planner_->Locate(position);
        current_chunk_id_ = location.cell_id;
        current_chunk_offset_ = location.cell_offset;
    }

    std::shared_ptr<PinnedScanInput>
    PinChunk(int64_t chunk_id) {
        if (pin_policy_ != ColumnInterface::ScanPinPolicy::ResultOwned) {
            if (cursor_input_ != nullptr) {
                if (cursor_chunk_id_ == chunk_id) {
                    return cursor_input_;
                }
                // Release ordinary per-Cell pins before acquiring the next.
                // AllCells keeps its complete pin set until destruction.
                ReleaseCursorInput();
            }
            cursor_input_ = std::make_shared<PinnedScanInput>(
                chunk_id,
                all_cell_pins_.empty() ? DemandPin(chunk_id)
                                       : all_cell_pins_[chunk_id]);
            cursor_chunk_id_ = chunk_id;
            return cursor_input_;
        }
        return std::make_shared<PinnedScanInput>(chunk_id, DemandPin(chunk_id));
    }

    std::shared_ptr<PinnedScanInput>
    BatchPin(const std::shared_ptr<PinnedScanInput>& input) const {
        return pin_policy_ == ColumnInterface::ScanPinPolicy::ResultOwned
                   ? input
                   : nullptr;
    }

    void
    ReleaseCursorInput() {
        cursor_input_.reset();
        cursor_chunk_id_ = -1;
    }

    PinWrapper<Chunk*>
    DemandPin(int64_t id) {
        return window_ ? window_->Pin(id, id) : column_->GetChunk(op_ctx_, id);
    }

    int64_t
    CandidateCell(int64_t id) {
        if (!planner_->CellRows(id))
            return -1;
        if (filter_ &&
            filter_->Source() ==
                ColumnFilter::MetricsSource::PreloadedStatistics &&
            ShouldSkipCell(id) &&
            (!column_->IsNullable() || !filter_->SkippedValidityRequired()))
            return -1;
        return id;
    }

    void
    FillValidityOnly(const std::shared_ptr<PinnedScanInput>& input,
                     Chunk* chunk,
                     ColumnInterface::ScanBatch* out) const {
        out->validity = chunk->Validity(current_chunk_offset_);
        out->owner = BatchPin(input);
    }

    void
    FillFixedWidth(const std::shared_ptr<PinnedScanInput>& input,
                   Chunk* chunk,
                   ColumnInterface::ScanBatch* out) const {
        auto* fixed_chunk = dynamic_cast<FixedWidthChunk*>(chunk);
        AssertInfo(fixed_chunk != nullptr,
                   "scan chunk {} is not fixed-width",
                   current_chunk_id_);
        const auto span = fixed_chunk->Span();
        AssertInfo(span.row_count() == planner_->CellRows(current_chunk_id_),
                   "scan chunk {} row count mismatch, metadata {}, span {}",
                   current_chunk_id_,
                   planner_->CellRows(current_chunk_id_),
                   span.row_count());
        out->values.target_type = target_type_;
        out->values.data = span.data();
        out->values.offset = current_chunk_offset_;
        out->values.byte_width = span.element_sizeof();
        out->validity = span.validity().Subview(current_chunk_offset_);
        out->owner = BatchPin(input);
    }

    void
    FillView(const std::shared_ptr<PinnedScanInput>& input,
             Chunk* chunk,
             ColumnInterface::ScanBatch* out) const {
        const auto range = std::make_pair(current_chunk_offset_, out->size);
        switch (target_type_) {
            case ColumnInterface::TargetType::StringView: {
                auto* string_chunk = dynamic_cast<StringChunk*>(chunk);
                AssertInfo(string_chunk != nullptr,
                           "scan chunk {} is not string-like",
                           current_chunk_id_);
                auto owner = std::make_shared<StringOwner>(
                    BatchPin(input), string_chunk->StringViews(range));
                out->values.target_type = target_type_;
                out->values.data = owner->views.first.data();
                out->values.offset = 0;
                out->values.byte_width = sizeof(std::string_view);
                FillViewValidity(owner->views.second, out);
                out->owner = std::move(owner);
                return;
            }
            case ColumnInterface::TargetType::Json: {
                auto* string_chunk = dynamic_cast<StringChunk*>(chunk);
                AssertInfo(string_chunk != nullptr,
                           "scan chunk {} is not JSON",
                           current_chunk_id_);
                auto owner = std::make_shared<JsonOwner>(
                    BatchPin(input), string_chunk->StringViews(range));
                out->values.target_type = target_type_;
                out->values.data = owner->values.data();
                out->values.offset = 0;
                out->values.byte_width = sizeof(Json);
                FillViewValidity(owner->views.second, out);
                out->owner = std::move(owner);
                return;
            }
            case ColumnInterface::TargetType::ArrayView: {
                auto* array_chunk = dynamic_cast<ArrayChunk*>(chunk);
                AssertInfo(array_chunk != nullptr,
                           "scan chunk {} is not an array",
                           current_chunk_id_);
                auto owner = std::make_shared<ArrayOwner>(
                    BatchPin(input), array_chunk->Views(range));
                out->values.target_type = target_type_;
                out->values.data = owner->views.first.data();
                out->values.offset = 0;
                out->values.byte_width = sizeof(ArrayView);
                FillViewValidity(owner->views.second, out);
                out->owner = std::move(owner);
                return;
            }
            case ColumnInterface::TargetType::ArrayValueView: {
                auto* array_chunk = dynamic_cast<ColumnarArrayChunk*>(chunk);
                AssertInfo(array_chunk != nullptr,
                           "scan chunk {} is not a recursive array",
                           current_chunk_id_);
                auto owner = std::make_shared<ArrayValueOwner>(
                    BatchPin(input), array_chunk->Views<ArrayValueView>(range));
                out->values.target_type = target_type_;
                out->values.data = owner->views.first.data();
                out->values.offset = 0;
                out->values.byte_width = sizeof(ArrayValueView);
                FillViewValidity(owner->views.second, out);
                out->owner = std::move(owner);
                return;
            }
            case ColumnInterface::TargetType::VectorArrayView: {
                auto* array_chunk = dynamic_cast<VectorArrayChunk*>(chunk);
                AssertInfo(array_chunk != nullptr,
                           "scan chunk {} is not a vector array",
                           current_chunk_id_);
                auto owner = std::make_shared<VectorArrayOwner>(
                    BatchPin(input), array_chunk->Views(range));
                out->values.target_type = target_type_;
                out->values.data = owner->views.first.data();
                out->values.offset = 0;
                out->values.byte_width = sizeof(VectorArrayView);
                FillViewValidity(owner->views.second, out);
                out->owner = std::move(owner);
                return;
            }
            default:
                ThrowInfo(ErrorCode::Unsupported,
                          "unsupported raw scan target type {}",
                          static_cast<int>(target_type_));
        }
    }

    void
    FillViewValidity(ValidityView validity,
                     ColumnInterface::ScanBatch* out) const {
        if (column_->IsNullable()) {
            out->validity = validity;
        }
    }

    void
    Advance(int64_t size) {
        scan_pos_ += size;
        current_chunk_offset_ += size;
        if (scan_pos_ == planner_->NumRows()) {
            current_chunk_id_ = planner_->NumCells();
            current_chunk_offset_ = 0;
            return;
        }

        if (current_chunk_offset_ == planner_->CellRows(current_chunk_id_)) {
            ++current_chunk_id_;
            current_chunk_offset_ = 0;
            while (current_chunk_id_ < planner_->NumCells() &&
                   planner_->CellRows(current_chunk_id_) == 0) {
                ++current_chunk_id_;
            }
        }
    }

    bool
    ShouldSkipCell(int64_t cell_id) {
        AssertInfo(
            filter_ != nullptr, "raw scan has no filter for Cell {}", cell_id);
        if (!batch_skip_decisions_.empty()) {
            auto& decision = batch_skip_decisions_[cell_id];
            if (decision < 0) {
                decision = filter_->CanSkipPhysicalCell(cell_id) ? 1 : 0;
            }
            return decision != 0;
        }
        if (window_ && filter_->Source() ==
                           ColumnFilter::MetricsSource::PreloadedStatistics) {
            // Cursor movement is monotone. Discard statistics for older windows.
            prefetched_skip_decisions_.erase(
                prefetched_skip_decisions_.begin(),
                prefetched_skip_decisions_.lower_bound(current_chunk_id_));
            auto it = prefetched_skip_decisions_.find(cell_id);
            if (it != prefetched_skip_decisions_.end())
                return it->second;
            return prefetched_skip_decisions_
                .emplace(cell_id, filter_->CanSkipPhysicalCell(cell_id))
                .first->second;
        }
        if (filter_cell_id_ != cell_id) {
            const bool skipped = filter_->CanSkipPhysicalCell(cell_id);
            filter_cell_skipped_ = skipped;
            filter_cell_id_ = cell_id;
        }
        return filter_cell_skipped_;
    }

    const RawColumnBase* column_;
    const RawColumnPlanner* planner_{nullptr};
    milvus::OpContext* op_ctx_;
    ColumnInterface::TargetType target_type_;
    ColumnInterface::ScanPinPolicy pin_policy_;
    ColumnFilterPtr filter_;
    int64_t scan_pos_{0};
    int64_t current_chunk_id_{0};
    int64_t current_chunk_offset_{0};
    std::vector<PinWrapper<Chunk*>> all_cell_pins_;
    std::shared_ptr<PinnedScanInput> cursor_input_;
    int64_t cursor_chunk_id_{-1};
    int64_t filter_cell_id_{-1};
    bool filter_cell_skipped_{false};
    std::vector<int8_t> batch_skip_decisions_;
    std::map<int64_t, bool> prefetched_skip_decisions_;
    std::unique_ptr<CellPrefetchWindow> window_;
};

}  // namespace detail

bool
ChunkStorage::CanSkipAll(OpContext* ctx,
                         const detail::ColumnFilterPtr& filter) const {
    if (!filter ||
        filter->Source() !=
            detail::ColumnFilter::MetricsSource::PreloadedStatistics) {
        return false;
    }
    Prepare(ctx);
    const auto count = num_chunks();
    for (int64_t id = 0; id < count; ++id) {
        if (!filter->CanSkipPhysicalCell(id)) {
            return false;
        }
    }
    return count != 0;
}

namespace {

// Element counts of rows [start, start + count) from adjacent list offsets.
void
CopyColumnarArrayLengths(const ColumnarArrayChunk& chunk,
                         int64_t start,
                         int64_t count,
                         int64_t* __restrict out) {
    const ArrayOffset* __restrict starts = chunk.offsets().data() + start;
    for (int64_t i = 0; i < count; ++i) {
        out[i] = static_cast<int64_t>(starts[i + 1] - starts[i]);
    }
}

}  // namespace

void
RawColumnBase::ReadArrayLengths(OpContext* ctx,
                                const ArrayLengthRows& rows,
                                const ArrayLengthConsumer& consume) const {
    AssertInfo(GetDefaultScanDataType() == DataType::ARRAY,
               "expected ARRAY column");
    Prepare(ctx);
    const auto total = static_cast<int64_t>(NumRows());
    const auto* range = std::get_if<RowRange>(&rows);
    const auto* offsets = std::get_if<OffsetView>(&rows);
    const auto count = range ? range->count : offsets->size;
    AssertInfo(
        count >= 0 && (range ? range->start >= 0 && range->start <= total &&
                                   count <= total - range->start
                             : count == 0 || offsets->HasData()),
        "invalid ARRAY length input");

    // The scratch bounds a batch, not the source pin: a sequential scan or
    // consecutive offsets in one Cell still pin it only once.
    constexpr int64_t kBatch = 1024;
    std::array<int64_t, kBatch> lengths;
    std::array<bool, kBatch> valid;
    const bool nullable = IsNullable();
    int64_t used = 0;
    auto flush = [&](int64_t end_pos) {
        consume({end_pos - used,
                 used,
                 lengths.data(),
                 nullable ? ValidityView::FromExpanded(valid.data())
                          : ValidityView{}});
        used = 0;
    };
    for (int64_t i = 0; i < count;) {
        const int64_t row = range ? range->start + i : offsets->AtUnchecked(i);
        if (row < 0 || row >= total) {
            ThrowInfo(ErrorCode::OutOfRange,
                      "ARRAY row {} outside [0,{})",
                      row,
                      total);
        }
        const auto [cell, local] = GetChunkIDByOffset(row);
        auto pin = GetChunk(ctx, cell);
        const Chunk* chunk = pin.get();
        const auto base = row - static_cast<int64_t>(local);
        const auto end = base + chunk->RowNums();
        AssertInfo(row < end && end <= total,
                   "invalid Raw ARRAY cell boundary");
        const auto* legacy = dynamic_cast<const ArrayChunk*>(chunk);
        const auto* native =
            legacy ? nullptr : dynamic_cast<const ColumnarArrayChunk*>(chunk);
        AssertInfo(legacy || native, "expected Raw ARRAY representation");
        if (range) {
            const auto stop = i + std::min(count - i, end - row);
            for (int64_t at = local; i < stop;) {
                // Unless it ends the Cell, a batch ends on a multiple of 64
                // input rows, so a consumer that writes one bit per row
                // writes whole words.
                const auto n = std::min(stop - i, kBatch - (i & 63));
                if (legacy) {
                    legacy->CopyLengths(at, n, lengths.data());
                } else {
                    CopyColumnarArrayLengths(*native, at, n, lengths.data());
                }
                consume({i, n, lengths.data(), chunk->Validity(at)});
                at += n;
                i += n;
            }
            continue;
        }
        const auto validity = chunk->Validity();
        int64_t next = row;
        do {
            const auto at = next - base;
            lengths[used] = legacy ? int64_t(legacy->LengthAt(at))
                                   : int64_t(native->offsets()[at + 1] -
                                             native->offsets()[at]);
            valid[used] = !validity || validity[at];
            ++i;
            if (++used == kBatch) {
                flush(i);
            }
            if (i == count) {
                break;
            }
            next = offsets->AtUnchecked(i);
        } while (next >= base && next < end);
    }
    if (used) {
        flush(count);
    }
}

RawColumnBase::ScanResult
RawColumnBase::Scan(milvus::OpContext* op_ctx,
                    const ScanOptions& options) const {
    const bool prefetch =
        options.prefetch && options.pin_policy != ScanPinPolicy::AllCells;
    const bool eager_prefetch = prefetch && options.prefetch_group == 0;
    // Keep whole-field warmup timings separate from ordinary data scans.
    std::optional<milvus::monitor::QueryStageTimer> timer;
    if (eager_prefetch && options.target_type == TargetType::None &&
        options.start_offset == 0 && !options.filter) {
        timer.emplace(milvus::monitor::QueryStage::FieldPrefetchPrepare);
    }
    Prepare(op_ctx);
    ValidateArrayViewTarget(options.target_type);
    if (options.output != ScanOutput::Data ||
        options.predicate != ScanPredicate::None) {
        return nullptr;
    }
    const auto data_type = GetDefaultScanDataType();
    if (!data_type.has_value()) {
        return nullptr;
    }
    AssertInfo(options.target_type == TargetType::None ||
                   CanReadAsTargetType(*data_type, options.target_type),
               "data scan target {} does not match column type {}",
               static_cast<int>(options.target_type),
               *data_type);
    std::vector<int8_t> skip_decisions;
    if (eager_prefetch) {
        const bool demand_eager = options.target_type != TargetType::None;
        if (demand_eager && op_ctx &&
            op_ctx->cancellation_token.isCancellationRequested()) {
            ThrowInfo(ErrorCode::FollyCancel, "raw scan cancelled");
        }
        // Validate typed scans before loading Cells. A warmup can also
        // target a column that only stores a suffix.
        const auto& bounds = options.target_type == TargetType::None
                                 ? GetNumRowsUntilChunk()
                                 : Planner().CellBoundaries();
        if (bounds.size() < 2) {
            return nullptr;
        }
        const auto start = options.start_offset;
        AssertInfo(start >= 0 && start <= bounds.back(),
                   "data scan start {} out of rows {}",
                   start,
                   bounds.back());
        // Search Cell ends so a warmup can start before a stored suffix.
        const auto first =
            start <= bounds.front()
                ? 0
                : std::upper_bound(bounds.begin() + 1, bounds.end(), start) -
                      (bounds.begin() + 1);
        const auto end = static_cast<int64_t>(bounds.size() - 1);
        const auto& filter = options.filter;
        const bool preloaded =
            filter &&
            filter->Source() ==
                detail::ColumnFilter::MetricsSource::PreloadedStatistics;
        const bool prune =
            preloaded && (!IsNullable() || !filter->SkippedValidityRequired());
        // Only typed scans reuse decisions in Next(). A warmup that
        // needs every Cell for validity can skip the predicate entirely.
        const bool remember =
            preloaded && options.target_type != TargetType::None && first < end;
        auto plan_and_prefetch = [&] {
            if (remember) {
                skip_decisions.assign(end, -1);
            }
            std::vector<int64_t> ids;
            ids.reserve(end - first);
            for (auto id = first; id < end; ++id) {
                if (bounds[id] == bounds[id + 1]) {
                    continue;
                }
                const bool skipped =
                    (prune || remember) && filter->CanSkipPhysicalCell(id);
                if (remember) {
                    skip_decisions[id] = skipped ? 1 : 0;
                }
                if (!prune || !skipped) {
                    ids.push_back(id);
                }
            }
            if (!ids.empty()) {
                if (timer) {
                    timer.emplace(
                        milvus::monitor::QueryStage::FieldPrefetchLoad);
                }
                PrefetchChunks(op_ctx, ids);
            }
        };
        if (demand_eager) {
            TryPrefetch(plan_and_prefetch);
        } else {
            plan_and_prefetch();
        }
        timer.reset();
        if (demand_eager && op_ctx &&
            op_ctx->cancellation_token.isCancellationRequested()) {
            ThrowInfo(ErrorCode::FollyCancel, "raw scan cancelled");
        }
        // A suffix can be warmed, but cannot provide a dense segment scan.
        if (bounds.front() != 0) {
            return nullptr;
        }
    }
    return std::make_unique<detail::RawScanCursor>(
        this, &Planner(), op_ctx, options, std::move(skip_decisions));
}

}  // namespace milvus
