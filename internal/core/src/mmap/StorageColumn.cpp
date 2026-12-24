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

#include "mmap/StorageColumn.h"

#include <algorithm>
#include <cstring>
#include <utility>

#include "cachinglayer/Utils.h"
#include "common/OpContext.h"
#include "milvus-storage/common/extend_status.h"
#include "mmap/ChunkedColumn.h"
#include "mmap/ChunkedColumnFilter.h"
#include "storage/Util.h"

namespace milvus {

static folly::CancellationToken
Token(const OpContext* ctx) {
    return ctx ? ctx->cancellation_token : folly::CancellationToken{};
}

static void
CheckStatus(const arrow::Status& status) {
    if (status.IsCancelled()) {
        ThrowInfo(ErrorCode::FollyCancel, "{}", status.ToString());
    }
    if (!status.ok()) {
        throw milvus_storage::ToSegcoreError(status);
    }
}

// The synchronous column API drives deferred continuations on its caller.
// No conversion or wait runs on the storage I/O callback thread.
template <typename T>
static T
Read(folly::SemiFuture<arrow::Result<T>> future) {
    auto result = cachinglayer::SemiInlineGet(std::move(future));
    CheckStatus(result.status());
    return std::move(result).ValueOrDie();
}

static std::shared_ptr<arrow::Array>
ColumnArray(const std::shared_ptr<arrow::RecordBatch>& batch,
            const FieldMeta& field,
            const std::string& name) {
    if (!batch || batch->num_columns() != 1) {
        ThrowInfo(ErrorCode::DataFormatBroken,
                  "Expected one column for field {}",
                  field.get_id().get());
    }
    auto array =
        storage::NormalizeExternalArrow(batch->column(0), field, false, name);
    if (array->length() != batch->num_rows() ||
        (!field.is_nullable() && array->null_count())) {
        ThrowInfo(ErrorCode::DataFormatBroken,
                  "Invalid row count or nulls for field {}",
                  field.get_id().get());
    }
    return array;
}

static std::shared_ptr<arrow::Array>
ReadChunk(const milvus_storage::api::LoadedColumn& column,
          const FieldMeta& field,
          const std::vector<int64_t>& bounds,
          OpContext* ctx,
          int64_t id) {
    AssertInfo(id >= 0 && static_cast<size_t>(id) < bounds.size() - 1,
               "Column chunk {} out of range",
               id);
    auto result =
        Read(column.accessor->scan_async(id, std::string{}, Token(ctx)));
    auto array = ColumnArray(result.batch, field, column.column_name);
    if (result.row_offset != bounds[id] ||
        result.next_row_offset != bounds[id + 1] ||
        array->length() != bounds[id + 1] - bounds[id]) {
        ThrowInfo(ErrorCode::DataFormatBroken,
                  "Inconsistent row range for field {} chunk {}",
                  field.get_id().get(),
                  id);
    }
    return array;
}

static Json
PaddedJson(std::string_view value) {
    simdjson::padded_string padded(value.data(), value.size());
    if (!padded.data()) {
        ThrowInfo(ErrorCode::MemAllocateFailed, "Failed to pad JSON value");
    }
    return Json(std::move(padded));
}

// Primitive scans can borrow Arrow's value buffer directly. These other
// targets need a descriptor array or unpacked bools owned by the batch.
struct StorageScanOwner {
    std::shared_ptr<arrow::Array> array;
    FixedVector<bool> booleans;
    std::vector<std::string_view> strings;
    std::vector<Json> json;
};

// Uncached takes own their selected values. In particular, retaining a
// single string result must not retain the entire source row group.
struct StorageTakeOwner {
    FixedVector<bool> validity;
    FixedVector<bool> skipped;
    FixedVector<bool> booleans;
    std::unique_ptr<uint8_t[]> fixed;
    std::vector<std::string> strings;
    std::vector<std::string_view> views;
    std::vector<Json> json;
};

class StorageTakeResult final : public TakeResult {
 public:
    StorageTakeResult(DataType type,
                      const TargetBitmapView* mask,
                      OwnedTakeData data)
        : type_(type), mask_(mask), data_(std::move(data)) {
    }

    int64_t
    Size() const override {
        return data_.size;
    }
    TargetType
    GetTargetType() const override {
        return data_.values.target_type;
    }
    DataType
    GetDataType() const override {
        return type_;
    }
    bool
    IsOwned() const override {
        return true;
    }
    OwnedTakeData
    GetOwn() const override {
        return data_;
    }

    bool
    NextBatch(TakeBatch* batch) override {
        AssertInfo(batch != nullptr, "Null take output");
        *batch = {};
        if (done_ || Size() == 0) {
            return false;
        }
        *batch = {data_.values, data_.validity, data_.data_skipped, Size()};
        done_ = true;
        return true;
    }

 private:
    TakeItemState
    PrepareItem(int64_t index, bool read_data) const override {
        AssertInfo(!mask_ || (*mask_)[index],
                   "Take position {} was excluded by the candidate mask",
                   index);
        return {!data_.validity || data_.validity[index],
                read_data && data_.data_skipped && data_.data_skipped[index]};
    }

    const void*
    FixedValueAt(int64_t index, TakeItemState& state) const override {
        if (!PrepareValue(index, state)) {
            return nullptr;
        }
        return static_cast<const uint8_t*>(data_.values.data) +
               index * data_.values.byte_width;
    }

    std::string_view
    StringViewAt(int64_t index, TakeItemState& state) const override {
        return PrepareValue(index, state)
                   ? data_.values.data_as<std::string_view>()[index]
                   : std::string_view{};
    }

    std::string_view
    JsonViewAt(int64_t index, TakeItemState& state) const override {
        return PrepareValue(index, state)
                   ? data_.values.data_as<Json>()[index].data()
                   : std::string_view{};
    }

    ArrayView
    ArrayAt(int64_t, TakeItemState&) const override {
        ThrowInfo(ErrorCode::Unsupported, "Scalar take cannot return an ARRAY");
    }

    const DataType type_;
    const TargetBitmapView* const mask_;
    const OwnedTakeData data_;
    bool done_ = false;
};

StorageColumn::StorageColumn(FieldMeta field_meta,
                             milvus_storage::api::LoadedColumn column)
    : field_(std::move(field_meta)), loaded_(std::move(column)) {
    AssertInfo(Supports(field_) && loaded_.accessor && loaded_.num_rows >= 0,
               "Invalid storage column for field {}",
               field_.get_id().get());
}

bool
StorageColumn::Supports(const FieldMeta& field) {
    const auto type = field.get_data_type();
    return IsNumericDataType(type) || type == DataType::TIMESTAMPTZ ||
           IsStringDataType(type) || IsJsonDataType(type) ||
           IsGeometryDataType(type);
}

ColumnInterface::ChunkReadMode
StorageColumn::GetChunkReadMode(TargetType target) const {
    AssertInfo(CanReadAsTargetType(field_.get_data_type(), target),
               "Invalid read target for field {}",
               field_.get_id().get());
    // Take materializes its input, so keep each read within a storage chunk.
    return ChunkReadMode::Block;
}

ColumnInterface::RowRange
StorageColumn::GetChunkRowRange(OpContext* ctx, int64_t row) const {
    AssertInfo(row >= 0 && row < loaded_.num_rows,
               "Row {} outside storage column",
               row);
    const auto& bounds = Boundaries(ctx);
    const auto id = milvus::GetChunkIDByOffset(row, bounds).first;
    return {bounds[id], bounds[id + 1] - bounds[id]};
}

const std::vector<int64_t>&
StorageColumn::Boundaries(OpContext* ctx) const {
    std::call_once(metadata_once_, [this, ctx] {
        auto infos = Read(loaded_.accessor->get_chunk_infos_async(Token(ctx)));
        std::vector<int64_t> bounds;
        bounds.reserve(infos->size() + 1);
        bounds.push_back(0);
        for (const auto& info : *infos) {
            if (info.global_row_end > NumRows() ||
                info.number_of_rows > info.global_row_end ||
                info.global_row_end - info.number_of_rows !=
                    static_cast<size_t>(bounds.back())) {
                ThrowInfo(ErrorCode::DataFormatBroken,
                          "Invalid chunk boundaries for field {}",
                          field_.get_id().get());
            }
            bounds.push_back(info.global_row_end);
        }
        if (bounds.back() != loaded_.num_rows) {
            ThrowInfo(ErrorCode::DataFormatBroken,
                      "Incomplete chunk coverage for field {}",
                      field_.get_id().get());
        }
        boundaries_ = std::move(bounds);
    });
    return boundaries_;
}

class StorageColumn::Cursor final : public ScanCursor {
 public:
    Cursor(const StorageColumn& column,
           OpContext* ctx,
           const ScanOptions& options)
        : column_(column),
          ctx_(ctx),
          target_(options.target_type),
          filter_(options.filter),
          position_(options.start_offset) {
        AssertInfo(position_ >= 0 && position_ <= column_.loaded_.num_rows,
                   "Scan starts outside column at {}",
                   position_);
        if (options.pin_policy == ScanPinPolicy::AllCells) {
            const auto& bounds = column_.Boundaries(ctx_);
            all_.reserve(bounds.size() - 1);
            for (size_t i = 0; i + 1 < bounds.size(); ++i) {
                all_.push_back(ReadChunk(
                    column_.loaded_, column_.field_, bounds, ctx_, i));
            }
        } else if (options.prefetch && position_ < column_.loaded_.num_rows) {
            CheckStatus(cachinglayer::SemiInlineGet(
                column_.loaded_.accessor->prefetch_async(
                    position_,
                    column_.loaded_.num_rows - position_,
                    Token(ctx_))));
        }
    }

    int64_t
    Position() const override {
        return position_;
    }

    void
    Seek(int64_t position) override {
        AssertInfo(
            position >= position_ && position <= column_.loaded_.num_rows,
            "Invalid forward seek to {}",
            position);
        position_ = position;
        if (position >= end_) {
            current_.reset();
        }
    }

    bool
    Next(int64_t length, ScanReadMode mode, ScanBatch* out) override {
        AssertInfo(out && length >= 0, "Invalid storage scan request");
        *out = {};
        if (length == 0 || position_ == column_.loaded_.num_rows) {
            return false;
        }
        const bool validity_only = mode == ScanReadMode::ValidityOnly;
        AssertInfo(
            validity_only ? column_.IsNullable() : target_ != TargetType::None,
            "Invalid storage scan mode");
        if (Token(ctx_).isCancellationRequested()) {
            ThrowInfo(ErrorCode::FollyCancel, "Storage scan canceled");
        }
        const auto& bounds = column_.Boundaries(ctx_);
        const auto [id, local] = milvus::GetChunkIDByOffset(position_, bounds);
        const auto size = std::min(length, bounds[id + 1] - position_);
        out->row_id_start = position_;
        out->size = size;
        out->data_skipped =
            !validity_only && filter_ && filter_->CanSkipPhysicalCell(id);
        if (out->data_skipped &&
            (!column_.IsNullable() || !filter_->SkippedValidityRequired())) {
            Seek(position_ + size);
            return true;
        }
        // A cursor may consume a row group over many small Next() calls.
        // Hold only the current source between those calls, never on the column.
        if (!current_ || position_ >= end_) {
            current_ =
                all_.empty()
                    ? ReadChunk(
                          column_.loaded_, column_.field_, bounds, ctx_, id)
                    : all_[id];
            end_ = bounds[id + 1];
        }
        const auto& array = *current_;
        if (array.null_bitmap_data()) {
            out->validity = ValidityView::FromPacked(array.null_bitmap_data())
                                .Subview(array.offset() + local);
        }
        if (validity_only || out->data_skipped) {
            out->owner = current_;
        } else if (IsFixedWidthTargetType(target_) &&
                   target_ != TargetType::Bool) {
            out->values = {target_,
                           array.data()->buffers[1]->data(),
                           array.offset() + static_cast<int64_t>(local),
                           static_cast<int32_t>(column_.field_.get_sizeof())};
            out->owner = current_;
        } else {
            auto owner = std::make_shared<StorageScanOwner>();
            owner->array = current_;
            if (target_ == TargetType::Bool) {
                const auto& source =
                    static_cast<const arrow::BooleanArray&>(array);
                owner->booleans.resize(size);
                for (int64_t i = 0; i < size; ++i) {
                    owner->booleans[i] =
                        source.IsValid(local + i) && source.Value(local + i);
                }
                out->values = {
                    target_, owner->booleans.data(), 0, sizeof(bool)};
            } else {
                const auto& source =
                    static_cast<const arrow::BinaryArray&>(array);
                if (target_ == TargetType::StringView) {
                    owner->strings.resize(size);
                    out->values = {target_,
                                   owner->strings.data(),
                                   0,
                                   sizeof(std::string_view)};
                } else {
                    owner->json.resize(size);
                    out->values = {
                        target_, owner->json.data(), 0, sizeof(Json)};
                }
                for (int64_t i = 0; i < size; ++i) {
                    if (source.IsValid(local + i)) {
                        const auto value = source.GetView(local + i);
                        if (target_ == TargetType::StringView) {
                            owner->strings[i] = value;
                        } else {
                            owner->json[i] = PaddedJson(value);
                        }
                    }
                }
            }
            out->owner = std::move(owner);
        }
        Seek(position_ + size);
        return true;
    }

 private:
    const StorageColumn& column_;
    OpContext* ctx_;
    const TargetType target_;
    const detail::ColumnFilterPtr filter_;
    int64_t position_;
    int64_t end_ = 0;
    std::shared_ptr<arrow::Array> current_;
    arrow::ArrayVector all_;
};

ScanResult
StorageColumn::Scan(OpContext* ctx, const ScanOptions& options) const {
    if (options.output != ScanOutput::Data ||
        options.predicate != ScanPredicate::None) {
        return nullptr;
    }
    AssertInfo(
        options.target_type == TargetType::None ||
            CanReadAsTargetType(field_.get_data_type(), options.target_type),
        "Invalid scan target for field {}",
        field_.get_id().get());
    return std::make_unique<Cursor>(*this, ctx, options);
}

TakeResultPtr
StorageColumn::Take(OpContext* ctx, TakeOptions options) const {
    const auto type = field_.get_data_type();
    const auto target = options.target_type;
    const auto count = options.offsets.size;
    const auto* mask = options.candidate_mask;
    AssertInfo(target == TargetType::None || CanReadAsTargetType(type, target),
               "Invalid take target for field {}",
               field_.get_id().get());
    AssertInfo(count >= 0 && (count == 0 || options.offsets.HasData()) &&
                   (!mask || mask->size() == count),
               "Invalid storage take offsets or candidate mask");
    if (Token(ctx).isCancellationRequested()) {
        ThrowInfo(ErrorCode::FollyCancel, "Storage take canceled");
    }

    auto owner = std::make_shared<StorageTakeOwner>();
    OwnedTakeData result;
    result.owner = owner;
    result.size = count;
    if (IsNullable()) {
        owner->validity.resize(count, true);
        result.validity = ValidityView::FromExpanded(owner->validity.data());
    }
    if (target == TargetType::StringView) {
        owner->strings.resize(count);
        owner->views.resize(count);
        result.values = {
            target, owner->views.data(), 0, sizeof(std::string_view)};
    } else if (target == TargetType::Json) {
        owner->json.resize(count);
        result.values = {target, owner->json.data(), 0, sizeof(Json)};
    } else if (target == TargetType::Bool) {
        owner->booleans.resize(count);
        result.values = {target, owner->booleans.data(), 0, sizeof(bool)};
    } else if (target != TargetType::None) {
        const auto width = field_.get_sizeof();
        owner->fixed = std::make_unique<uint8_t[]>(count * width);
        result.values = {
            target, owner->fixed.get(), 0, static_cast<int32_t>(width)};
    }

    // Selection is by request position. A masked position must not even
    // dereference its offset, which can be an invalid sentinel.
    const bool filter = options.filter && target != TargetType::None;
    if (mask || filter) {
        owner->skipped.resize(count, false);
        result.data_skipped = ValidityView::FromExpanded(owner->skipped.data());
    }
    std::vector<int64_t> selected;
    selected.reserve(mask ? mask->count() : count);
    for (int64_t i = 0; i < count; ++i) {
        if (mask && !(*mask)[i]) {
            owner->skipped[i] = true;
            continue;
        }
        const auto offset = options.offsets[i];
        AssertInfo(offset >= 0 && offset < loaded_.num_rows,
                   "Take offset {} out of range",
                   offset);
        if (filter) {
            const auto id =
                milvus::GetChunkIDByOffset(offset, Boundaries(ctx)).first;
            owner->skipped[i] = options.filter->CanSkipPhysicalCell(id);
        }
        if (IsNullable() ||
            (target != TargetType::None && (!filter || !owner->skipped[i]))) {
            selected.push_back(offset);
        }
    }
    if (!selected.empty()) {
        const auto selected_count = selected.size();
        auto data =
            Read(loaded_.accessor->take_async(std::move(selected), Token(ctx)));
        if (data.rows.size() != selected_count) {
            ThrowInfo(ErrorCode::DataFormatBroken,
                      "Incomplete storage take for field {}",
                      field_.get_id().get());
        }
        arrow::ArrayVector arrays;
        arrays.reserve(data.batches.size());
        for (const auto& batch : data.batches) {
            arrays.push_back(ColumnArray(batch, field_, loaded_.column_name));
        }
        size_t source = 0;
        for (int64_t i = 0; i < count; ++i) {
            const bool skipped = result.data_skipped && result.data_skipped[i];
            if ((mask && !(*mask)[i]) || (!IsNullable() && skipped)) {
                continue;
            }
            const auto [index, row] = data.rows[source++];
            if (index < 0 || static_cast<size_t>(index) >= arrays.size() ||
                row < 0 || row >= arrays[index]->length()) {
                ThrowInfo(ErrorCode::DataFormatBroken,
                          "Invalid storage take reference for field {}",
                          field_.get_id().get());
            }
            const auto& array = *arrays[index];
            if (array.IsNull(row)) {
                owner->validity[i] = false;
                continue;
            }
            if (skipped || target == TargetType::None) {
                continue;
            }
            if (target == TargetType::StringView ||
                target == TargetType::Json) {
                const auto value =
                    static_cast<const arrow::BinaryArray&>(array).GetView(row);
                if (target == TargetType::StringView) {
                    owner->strings[i] = value;
                    owner->views[i] = owner->strings[i];
                } else {
                    owner->json[i] = PaddedJson(value);
                }
            } else if (target == TargetType::Bool) {
                owner->booleans[i] =
                    static_cast<const arrow::BooleanArray&>(array).Value(row);
            } else {
                const auto width = result.values.byte_width;
                std::memcpy(owner->fixed.get() + i * width,
                            array.data()->buffers[1]->data() +
                                (array.offset() + row) * width,
                            width);
            }
        }
    }
    return std::make_unique<StorageTakeResult>(type, mask, std::move(result));
}

}  // namespace milvus
