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
#include <exception>
#include <numeric>
#include <optional>
#include <unordered_map>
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

// The synchronous column API drives deferred continuations on its caller.
// No conversion or wait runs on the storage I/O callback thread.
template <typename StartRead>
static auto
Read(StartRead&& start) {
    try {
        auto result = cachinglayer::SemiInlineGet(start());
        if (!result.ok()) {
            throw milvus_storage::ToSegcoreError(result.status());
        }
        return std::move(result).ValueOrDie();
    } catch (const SegcoreError&) {
        throw;
    } catch (...) {
        // Accessor setup and exceptional futures use the same mapping as
        // errors returned through Arrow.
        throw milvus_storage::ToSegcoreError(
            milvus_storage::StatusFromException(std::current_exception()));
    }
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
    auto result = Read([&] {
        return column.accessor->scan_async(id, std::string{}, Token(ctx));
    });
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

// CurrentCell reads only the selected rows of one logical chunk. Positions
// preserve request order even when offsets alternate between chunks.
struct StorageTakeRequest {
    struct Location {
        size_t group;
        int64_t local;
    };

    FieldMeta field;
    std::shared_ptr<const milvus_storage::api::ColumnAccessor> accessor;
    std::string column_name;
    folly::CancellationToken token;
    TakeOptions options;
    std::vector<Location> locations{};
    std::vector<std::vector<int64_t>> groups{};
    FixedVector<bool> skipped{};

    bool
    DeferSkippedValidity() const {
        return field.is_nullable() && options.filter &&
               !options.filter->SkippedValidityRequired();
    }

    OwnedTakeData
    Gather(std::optional<size_t> group = std::nullopt,
           bool validity_only = false) const;
};

// IsValid() must still see real nulls after GetOwn(). Batch results can
// outlive the input offsets, so retain the skipped rows by position.
struct DeferredTakeValidity {
    explicit DeferredTakeValidity(const StorageTakeRequest& request)
        : source{request.field,
                 request.accessor,
                 request.column_name,
                 request.token,
                 {}},
          offsets(request.options.offsets.size, -1) {
    }

    StorageTakeRequest source;
    std::vector<int64_t> offsets;
};

class StorageTakeResult final : public TakeResult {
 public:
    StorageTakeResult(StorageTakeRequest request,
                      std::unique_ptr<DeferredTakeValidity> deferred)
        : type_(request.field.get_data_type()),
          target_(request.options.target_type),
          count_(request.options.offsets.size),
          mask_(request.options.candidate_mask),
          request_(std::move(request)),
          deferred_(std::move(deferred)) {
        if (request_->options.pin_policy == TakePinPolicy::Batch) {
            GetOwn();
        }
    }

    int64_t
    Size() const override {
        return count_;
    }
    TargetType
    GetTargetType() const override {
        return target_;
    }
    DataType
    GetDataType() const override {
        return type_;
    }
    bool
    IsOwned() const override {
        return !request_;
    }
    OwnedTakeData
    GetOwn() const override {
        if (request_) {
            ResetBorrowedPin();
            data_ = request_->Gather();
            request_.reset();
        }
        return data_;
    }

    bool
    NextBatch(TakeBatch* batch) override {
        AssertInfo(batch != nullptr, "Null take output");
        *batch = {};
        if (next_ == Size()) {
            ResetBorrowedPin();
            return false;
        }
        const auto local = Select(next_);
        auto end = Size();
        if (request_) {
            end = next_ + 1;
            while (end < Size() && request_->locations[end].group == current_) {
                ++end;
            }
        }
        *batch = {data_.values,
                  data_.validity.Subview(local),
                  data_.data_skipped.Subview(local),
                  end - next_};
        batch->values.offset += local;
        next_ = end;
        return true;
    }

 private:
    void
    ResetBorrowedPin() const noexcept override {
        if (request_) {
            data_ = {};
            current_.reset();
        }
    }

    int64_t
    Select(int64_t index, bool read_data = true) const {
        if (!request_) {
            return index;
        }
        // Dense getter ranges and other single-chunk requests already have
        // the final layout. The first data read can release the plan.
        if (request_->groups.empty()) {
            if (read_data || target_ == TargetType::None) {
                GetOwn();
            } else if (!data_.owner) {
                data_ = request_->Gather(std::nullopt, true);
            }
            return index;
        }
        const auto [group, local] = request_->locations[index];
        if (current_ != group ||
            (read_data && data_.values.target_type != target_)) {
            ResetBorrowedPin();
            data_ = request_->Gather(group, !read_data);
            current_ = group;
        }
        return local;
    }

    TakeItemState
    PrepareItem(int64_t index, bool read_data) const override {
        AssertInfo(!mask_ || (*mask_)[index],
                   "Take position {} was excluded by the candidate mask",
                   index);
        if (!read_data) {
            if (request_ && !request_->field.is_nullable()) {
                return {};
            }
            if (deferred_ && deferred_->offsets[index] >= 0) {
                auto& source = deferred_->source;
                source.options.offsets =
                    OffsetView::Range(deferred_->offsets[index], 1);
                return {source.Gather().validity[0], false};
            }
        }
        const auto local = Select(index, read_data);
        return {!data_.validity || data_.validity[local],
                read_data && data_.data_skipped && data_.data_skipped[local]};
    }

    const void*
    FixedValueAt(int64_t index, TakeItemState& state) const override {
        if (!PrepareValue(index, state)) {
            return nullptr;
        }
        return static_cast<const uint8_t*>(data_.values.data) +
               LocalIndex(index) * data_.values.byte_width;
    }

    int64_t
    LocalIndex(int64_t index) const {
        return request_ ? request_->locations[index].local : index;
    }

    std::string_view
    StringViewAt(int64_t index, TakeItemState& state) const override {
        return PrepareValue(index, state)
                   ? data_.values.data_as<std::string_view>()[LocalIndex(index)]
                   : std::string_view{};
    }

    std::string_view
    JsonViewAt(int64_t index, TakeItemState& state) const override {
        return PrepareValue(index, state)
                   ? data_.values.data_as<Json>()[LocalIndex(index)].data()
                   : std::string_view{};
    }

    ArrayView
    ArrayAt(int64_t, TakeItemState&) const override {
        ThrowInfo(ErrorCode::Unsupported, "Scalar take cannot return an ARRAY");
    }

    const DataType type_;
    const TargetType target_;
    const int64_t count_;
    const TargetBitmapView* const mask_;
    mutable std::optional<StorageTakeRequest> request_;
    const std::unique_ptr<DeferredTakeValidity> deferred_;
    mutable OwnedTakeData data_;
    mutable std::optional<size_t> current_;
    int64_t next_ = 0;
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
        auto infos = Read([&] {
            return loaded_.accessor->get_chunk_infos_async(Token(ctx));
        });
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

OwnedTakeData
StorageTakeRequest::Gather(std::optional<size_t> group,
                           bool validity_only) const {
    const auto target = validity_only ? TargetType::None : options.target_type;
    const auto count = group ? static_cast<int64_t>(groups[*group].size())
                             : options.offsets.size;
    auto owner = std::make_shared<StorageTakeOwner>();
    OwnedTakeData result;
    result.owner = owner;
    result.size = count;
    if (field.is_nullable()) {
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
        const auto width = field.get_sizeof();
        owner->fixed = std::make_unique<uint8_t[]>(count * width);
        result.values = {
            target, owner->fixed.get(), 0, static_cast<int32_t>(width)};
    }

    if (!skipped.empty()) {
        owner->skipped.resize(count, false);
        result.data_skipped = ValidityView::FromExpanded(owner->skipped.data());
    }
    // Batch and single-chunk requests use input order directly. GetOwn
    // scatters one chunk at a time and releases its Arrow batches before the next read.
    const auto first = group.value_or(0);
    const auto end = group ? first + 1 : std::max<size_t>(1, groups.size());
    const bool scatter = !skipped.empty() || (!group && !groups.empty());
    const bool prune_skipped = !field.is_nullable() || DeferSkippedValidity();
    for (auto id = first; id < end; ++id) {
        if (token.isCancellationRequested()) {
            ThrowInfo(ErrorCode::FollyCancel, "Storage take canceled");
        }
        const auto size =
            groups.empty() ? count : static_cast<int64_t>(groups[id].size());
        std::vector<int64_t> selected;
        std::vector<int64_t> destinations;
        selected.reserve(size);
        if (scatter) {
            destinations.reserve(size);
        }
        for (int64_t j = 0; j < size; ++j) {
            const auto pos = groups.empty() ? j : groups[id][j];
            const auto dest = group ? j : pos;
            const bool skip = !skipped.empty() && skipped[pos];
            if (skip) {
                owner->skipped[dest] = true;
            }
            if ((options.candidate_mask && !(*options.candidate_mask)[pos]) ||
                (skip && prune_skipped) ||
                (!field.is_nullable() && target == TargetType::None)) {
                continue;
            }
            selected.push_back(options.offsets[pos]);
            if (scatter) {
                destinations.push_back(dest);
            }
        }
        if (selected.empty()) {
            continue;
        }
        const auto selected_count = selected.size();
        auto data = Read([&] {
            return accessor->take_async(
                std::move(selected), /*parallelism_hint=*/1, token);
        });
        if (data.rows.size() != selected_count) {
            ThrowInfo(ErrorCode::DataFormatBroken,
                      "Incomplete storage take for field {}",
                      field.get_id().get());
        }
        arrow::ArrayVector arrays;
        arrays.reserve(data.batches.size());
        for (const auto& batch : data.batches) {
            arrays.push_back(ColumnArray(batch, field, column_name));
        }
        for (size_t j = 0; j < selected_count; ++j) {
            const auto i = scatter ? destinations[j] : static_cast<int64_t>(j);
            const bool skip = result.data_skipped && result.data_skipped[i];
            const auto [index, row] = data.rows[j];
            if (index < 0 || static_cast<size_t>(index) >= arrays.size() ||
                row < 0 || row >= arrays[index]->length()) {
                ThrowInfo(ErrorCode::DataFormatBroken,
                          "Invalid storage take reference for field {}",
                          field.get_id().get());
            }
            const auto& array = *arrays[index];
            if (array.IsNull(row)) {
                owner->validity[i] = false;
                continue;
            }
            if (skip || target == TargetType::None) {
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
    return result;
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

    StorageTakeRequest request{
        field_, loaded_.accessor, loaded_.column_name, Token(ctx), options};
    const bool filter = options.filter && target != TargetType::None;
    const bool split = options.pin_policy == TakePinPolicy::CurrentCell &&
                       count > 1 &&
                       (IsNullable() || target != TargetType::None);
    const auto* bounds =
        (filter || split) && count > 0 && (!mask || !mask->none())
            ? &Boundaries(ctx)
            : nullptr;
    if (mask || filter) {
        request.skipped.resize(count, false);
    }

    const bool defer_validity = request.DeferSkippedValidity();
    std::unique_ptr<DeferredTakeValidity> deferred;
    std::unordered_map<size_t, size_t> group_ids;
    size_t group = 0;
    for (int64_t i = 0; i < count; ++i) {
        if (mask && !(*mask)[i]) {
            // Masked offsets may be sentinels. Keep their slots in the current run.
            request.skipped[i] = true;
        } else {
            const auto offset = options.offsets[i];
            AssertInfo(offset >= 0 && offset < loaded_.num_rows,
                       "Take offset {} out of range",
                       offset);
            if (!bounds) {
                continue;
            }
            const auto id = milvus::GetChunkIDByOffset(offset, *bounds).first;
            if (filter) {
                request.skipped[i] = options.filter->CanSkipPhysicalCell(id);
                if (defer_validity && request.skipped[i]) {
                    if (!deferred) {
                        deferred =
                            std::make_unique<DeferredTakeValidity>(request);
                    }
                    deferred->offsets[i] = offset;
                }
            }
            if (split) {
                group =
                    group_ids.try_emplace(id, group_ids.size()).first->second;
            }
        }

        // A single chunk, including ColumnGetter's dense range, needs no
        // position map. Start one only when the second chunk is encountered.
        if (group_ids.size() < 2) {
            continue;
        }
        if (request.groups.empty()) {
            auto& first = request.groups.emplace_back(i);
            std::iota(first.begin(), first.end(), int64_t{0});
        }
        if (group == request.groups.size()) {
            request.groups.emplace_back();
        }
        request.groups[group].push_back(i);
    }
    if (!request.groups.empty()) {
        request.locations.resize(count);
        for (size_t id = 0; id < request.groups.size(); ++id) {
            const auto& positions = request.groups[id];
            for (size_t j = 0; j < positions.size(); ++j) {
                request.locations[positions[j]] = {id, static_cast<int64_t>(j)};
            }
        }
    }
    return std::make_unique<StorageTakeResult>(std::move(request),
                                               std::move(deferred));
}

}  // namespace milvus
