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

#include "segcore/GrowingColumn.h"

#include <algorithm>
#include <array>
#include <numeric>

#include "common/Consts.h"
#include "mmap/ChunkedColumnFilter.h"

namespace milvus::segcore {

bool
GrowingColumn::Supports(TargetType target) const {
    const auto type = field_.get_data_type();
    if (target == TargetType::None) {
        return true;
    }
    if (type == DataType::VECTOR_ARRAY) {
        return target == TargetType::VectorArrayView;
    }
    // TEXT slots are LOB references, not user-visible strings. Vector storage
    // may be compact or owned by an index; neither is a scalar value source.
    if (type == DataType::TEXT || IsVectorDataType(type)) {
        return false;
    }
    if (type == DataType::ARRAY) {
        // The legacy ArrayView cannot expose element validity.
        if (target == TargetType::ArrayView &&
            field_.has_nullable_array_element()) {
            ThrowInfo(ErrorCode::NotImplemented,
                      "expressions on element-nullable array field {} are "
                      "not supported yet",
                      field_.get_name().get());
        }
        return target == (field_.is_native_list_array()
                              ? TargetType::ArrayValueView
                              : TargetType::ArrayView);
    }
    return CanReadAsTargetType(type, target);
}

// Publication bounds the read, not the capacity of the last allocated block.
// Latch the storage generation after the bound; later appends cannot move it.
class GrowingColumn::Reader {
 public:
    explicit Reader(const GrowingColumn& column, TargetType target)
        : rows(column.NumRows()),
          slot_size(target == TargetType::None ? 0
                    : target == TargetType::VectorArrayView
                        ? sizeof(VectorArrayView)
                        : column.storage_->get_element_size()),
          heap_strings(target == TargetType::StringView &&
                       !static_cast<const ConcurrentVector<std::string>&>(
                            *column.storage_)
                            .is_mmap()),
          column_(column.shared_from_this()),
          chunks_(column.storage_->acquire_chunks()),
          width_(column.storage_->get_size_per_chunk()) {
    }

    bool
    Contains(int64_t row) const {
        return row >= first_ && row < end;
    }

    void
    CheckRow(int64_t row) const {
        AssertInfo(row >= 0 && row < rows,
                   "growing row {} outside published prefix [0,{})",
                   row,
                   rows);
    }

    void
    Select(int64_t row) {
        if (Contains(row)) {
            return;
        }
        CheckRow(row);
        // Sequential scans reach a block boundary exactly. Only random access
        // and a Seek across blocks need to translate the segment offset.
        id = row == end ? id + 1 : row / width_;
        first_ = id * width_;
        end = first_ + std::min(width_, rows - first_);
        data_ = nullptr;
        valid_ = nullptr;
    }

    const bool*
    Validity(int64_t row) {
        if (!column_->validity_) {
            return nullptr;
        }
        if (!valid_) {
            valid_ = column_->validity_->get_chunk_data(first_);
        }
        return valid_ + Local(row);
    }

    const void*
    Data() {
        if (!data_) {
            data_ = column_->storage_->get_chunk_data(chunks_, id);
        }
        return data_;
    }

    int64_t
    Local(int64_t row) const {
        return row - first_;
    }

    void
    ReadVectorArrayRange(int64_t row,
                         int64_t count,
                         std::vector<VectorArrayView>& out) {
        const auto& storage = *column_->storage_;
        out.clear();
        out.resize(count);
        if (!storage.is_mapping_storage()) {
            std::copy_n(
                static_cast<const VectorArrayView*>(Data()) + Local(row),
                count,
                out.begin());
            return;
        }
        // Nullable VECTOR_ARRAY stores only valid rows. Translate a range in
        // one pass, as in the Growing vector-array reader, not once per row.
        std::vector<int64_t> logical(count);
        std::iota(logical.begin(), logical.end(), row);
        FixedVector<bool> valid(count);
        std::vector<int64_t> physical;
        storage.get_offset_mapping().FilterValidLogicalOffsets(
            logical.data(), count, valid.data(), physical);
        size_t next = 0;
        for (int64_t i = 0; i < count; ++i) {
            if (valid[i]) {
                const auto offset = physical[next++];
                out[i] =
                    static_cast<const VectorArrayView*>(storage.get_chunk_data(
                        chunks_, offset / width_))[offset % width_];
            }
        }
    }

    template <typename T>
    T
    Value(int64_t row) {
        const auto local = Local(row);
        if constexpr (std::is_same_v<T, std::string_view>) {
            if (heap_strings) {
                return static_cast<const std::string*>(Data())[local];
            }
        } else if constexpr (std::is_same_v<T, Json>) {
            // Borrow bytes (heap JSON objects otherwise deep-copy on copy).
            return Json(
                std::string_view(static_cast<const Json*>(Data())[local]));
        } else if constexpr (std::is_same_v<T, VectorArrayView>) {
            if (column_->storage_->is_mapping_storage()) {
                const auto physical =
                    column_->storage_->get_offset_mapping().GetPhysicalOffset(
                        row);
                AssertInfo(physical >= 0,
                           "valid VECTOR_ARRAY row {} has no physical offset",
                           row);
                return static_cast<const T*>(column_->storage_->get_chunk_data(
                    chunks_, physical / width_))[physical % width_];
            }
        }
        return static_cast<const T*>(Data())[local];
    }

    const int64_t rows;
    const int32_t slot_size;
    const bool heap_strings;
    int64_t id = -1;
    int64_t end = 0;

 private:
    std::shared_ptr<const GrowingColumn> column_;
    ChunkSnapshot chunks_;
    const int64_t width_;
    int64_t first_ = 0;
    const void* data_ = nullptr;
    const bool* valid_ = nullptr;
};

class GrowingColumn::Cursor final : public ScanCursor {
 public:
    Cursor(const GrowingColumn& column, const ScanOptions& options)
        : reader_(column, options.target_type),
          target_(options.target_type),
          filter_(options.filter),
          nullable_(column.IsNullable()) {
        Seek(options.start_offset);
    }

    int64_t
    Position() const override {
        return position_;
    }

    void
    Seek(int64_t next) override {
        AssertInfo(next >= position_ && next <= reader_.rows,
                   "invalid growing Scan seek from {} to {} (rows {})",
                   position_,
                   next,
                   reader_.rows);
        position_ = next;
    }

    bool
    Next(int64_t max_rows, ScanReadMode mode, ScanBatch* out) override {
        AssertInfo(out && max_rows >= 0, "invalid growing Scan request");
        *out = {};
        if (max_rows == 0 || position_ == reader_.rows) {
            return false;
        }
        const bool validity_only = mode == ScanReadMode::ValidityOnly;
        AssertInfo(validity_only ? nullable_ : target_ != TargetType::None,
                   "invalid growing Scan read mode for target {}",
                   static_cast<int>(target_));
        reader_.Select(position_);
        out->row_id_start = position_;
        out->size = std::min(max_rows, reader_.end - position_);
        out->validity = ValidityView::FromExpanded(reader_.Validity(position_));
        if (!validity_only) {
            if (filter_ && filter_cell_ != reader_.id) {
                skipped_ = filter_->CanSkipPhysicalCell(reader_.id);
                filter_cell_ = reader_.id;
            }
            out->data_skipped = skipped_;
            if (!skipped_) {
                if (target_ == TargetType::VectorArrayView) {
                    reader_.ReadVectorArrayRange(
                        position_, out->size, vector_arrays_);
                    out->values = {target_,
                                   vector_arrays_.data(),
                                   0,
                                   sizeof(VectorArrayView)};
                } else if (reader_.heap_strings) {
                    auto* strings =
                        static_cast<const std::string*>(reader_.Data()) +
                        reader_.Local(position_);
                    views_.assign(strings, strings + out->size);
                    out->values = {
                        target_, views_.data(), 0, sizeof(std::string_view)};
                } else {
                    out->values = {target_,
                                   reader_.Data(),
                                   reader_.Local(position_),
                                   reader_.slot_size};
                }
            }
        }
        position_ += out->size;
        return true;
    }

 private:
    Reader reader_;
    TargetType target_;
    detail::ColumnFilterPtr filter_;
    bool nullable_;
    int64_t position_ = 0;
    int64_t filter_cell_ = -1;
    bool skipped_ = false;
    std::vector<std::string_view> views_;
    std::vector<VectorArrayView> vector_arrays_;
};

GrowingColumn::ScanResult
GrowingColumn::Scan(OpContext*, const ScanOptions& options) const {
    if (options.output != ScanOutput::Data ||
        options.predicate != ScanPredicate::None ||
        !Supports(options.target_type)) {
        return nullptr;
    }
    return std::make_unique<Cursor>(*this, options);
}

class GrowingColumn::Result final : public TakeResult {
 public:
    Result(const GrowingColumn& column, TakeOptions options)
        : reader_(column, options.target_type),
          options_(std::move(options)),
          type_(column.field_.get_data_type()),
          nullable_(column.IsNullable()) {
        const auto count = Size();
        AssertInfo(count >= 0 && (count == 0 || options_.offsets.data) &&
                       (!options_.candidate_mask ||
                        options_.candidate_mask->size() == count),
                   "invalid growing Take input");
        if (options_.target_type == TargetType::None && nullable_ &&
            count > 0) {
            // Snapshot only the requested validity under one read lock, just
            // like the legacy bulk read. Report invalid rows only on access.
            cached_validity_ = std::make_unique_for_overwrite<bool[]>(count);
            column.validity_->bulk_is_valid(
                count,
                [this](int64_t i) {
                    if (options_.candidate_mask &&
                        !(*options_.candidate_mask)[i]) {
                        return INVALID_SEG_OFFSET;
                    }
                    const auto row = options_.offsets.AtUnchecked(i);
                    return row < reader_.rows ? row : INVALID_SEG_OFFSET;
                },
                cached_validity_.get());
        }
    }

    int64_t
    Size() const override {
        return options_.offsets.size;
    }
    TargetType
    GetTargetType() const override {
        return options_.target_type;
    }
    DataType
    GetDataType() const override {
        return type_;
    }
    bool
    IsOwned() const override {
        return owned_.owner != nullptr;
    }

    OwnedTakeData
    GetOwn() const override {
        if (!IsOwned()) {
            owned_ = Gather(true, 0, Size());
        }
        return owned_;
    }

    bool
    NextBatch(TakeBatch* out) override {
        AssertInfo(out != nullptr, "null growing Take batch");
        *out = {};
        if (next_ == Size()) {
            return false;
        }
        const auto begin = next_;
        if (IsOwned()) {
            auto values = owned_.values;
            values.offset += begin;
            *out = {values,
                    owned_.validity.Subview(begin),
                    owned_.data_skipped.Subview(begin),
                    Size() - begin};
            next_ = Size();
            return true;
        }
        auto stop = Size();
        // Growing has no Cell pins. Only borrowed VARCHAR needs a short batch:
        // Grep can stop after this block without reading the rest of the input.
        if (type_ == DataType::VARCHAR &&
            options_.target_type == TargetType::StringView) {
            bool selected = false;
            for (int64_t i = begin; i < Size(); ++i) {
                if (options_.candidate_mask && !(*options_.candidate_mask)[i])
                    continue;
                const auto row = options_.offsets.AtUnchecked(i);
                if (!selected) {
                    reader_.Select(row);
                    selected = true;
                } else if (!reader_.Contains(row)) {
                    stop = i;
                    break;
                }
            }
        }
        batch_ = Gather(false, begin, stop - begin);
        *out = {
            batch_.values, batch_.validity, batch_.data_skipped, stop - begin};
        next_ = stop;
        return true;
    }

 protected:
    TakeItemState
    PrepareItem(int64_t i, bool read_data) const override {
        AssertInfo(!options_.candidate_mask || (*options_.candidate_mask)[i],
                   "Take position {} was excluded by the candidate mask",
                   i);
        const auto row = options_.offsets.AtUnchecked(i);
        if (!read_data && options_.target_type == TargetType::None) {
            reader_.CheckRow(row);
            return {!cached_validity_ || cached_validity_[i], false};
        }
        row_ = row;
        reader_.Select(row_);
        auto* valid = reader_.Validity(row_);
        if (read_data && options_.filter && filter_cell_ != reader_.id) {
            skipped_ = options_.filter->CanSkipPhysicalCell(reader_.id);
            filter_cell_ = reader_.id;
        }
        return {!valid || *valid, read_data && skipped_};
    }

    const void*
    FixedValueAt(int64_t i, TakeItemState& state) const override {
        return PrepareValue(i, state)
                   ? static_cast<const char*>(reader_.Data()) +
                         reader_.Local(row_) * reader_.slot_size
                   : nullptr;
    }

    std::string_view
    StringViewAt(int64_t i, TakeItemState& state) const override {
        return PrepareValue(i, state) ? reader_.Value<std::string_view>(row_)
                                      : std::string_view{};
    }

    std::string_view
    JsonViewAt(int64_t i, TakeItemState& state) const override {
        return PrepareValue(i, state)
                   ? std::string_view(static_cast<const Json*>(
                         reader_.Data())[reader_.Local(row_)])
                   : std::string_view{};
    }

    ArrayView
    ArrayAt(int64_t i, TakeItemState& state) const override {
        return PrepareValue(i, state) ? reader_.Value<ArrayView>(row_)
                                      : ArrayView{};
    }

    ArrayValueView
    ArrayValueAt(int64_t i, TakeItemState& state) const override {
        return PrepareValue(i, state) ? reader_.Value<ArrayValueView>(row_)
                                      : ArrayValueView{};
    }

    VectorArrayView
    VectorArrayAt(int64_t i, TakeItemState& state) const override {
        return PrepareValue(i, state) ? reader_.Value<VectorArrayView>(row_)
                                      : VectorArrayView{};
    }

 private:
    OwnedTakeData
    Gather(bool own, int64_t begin, int64_t count) const {
        const auto collect = [&]<typename T>() {
            using Backing = std::conditional_t<
                std::is_same_v<T, std::string_view>,
                std::string,
                std::conditional_t<
                    std::is_same_v<T, ArrayView>,
                    Array,
                    std::conditional_t<std::is_same_v<T, VectorArrayView>,
                                       VectorArray,
                                       ArrayValue>>>;
            struct Storage {
                FixedVector<T> values;
                std::vector<Backing> backing;
                FixedVector<bool> valid;
                FixedVector<bool> skipped;
            };
            // The target type is fixed for this Take. Reuse the borrowed
            // batch's buffers; an escaping GetOwn result must be independent.
            const auto storage =
                !own && batch_.owner
                    ? std::static_pointer_cast<Storage>(batch_.owner)
                    : std::make_shared<Storage>();
            storage->skipped.clear();
            if constexpr (!std::is_same_v<T, std::nullptr_t>) {
                storage->values.clear();
                storage->values.resize(count);
            }
            if (nullable_) {
                storage->valid.clear();
                storage->valid.resize(count);
            }
            if constexpr (std::is_same_v<T, std::string_view> ||
                          std::is_same_v<T, ArrayView> ||
                          std::is_same_v<T, ArrayValueView> ||
                          std::is_same_v<T, VectorArrayView>) {
                if (own) {
                    storage->backing.resize(count);
                }
            }
            for (int64_t i = 0; i < count; ++i) {
                if (options_.candidate_mask &&
                    !(*options_.candidate_mask)[begin + i]) {
                    if (storage->skipped.empty())
                        storage->skipped.resize(count);
                    storage->skipped[i] = true;
                    continue;
                }
                const auto state =
                    PrepareItem(begin + i, !std::is_same_v<T, std::nullptr_t>);
                if (nullable_)
                    storage->valid[i] = state.is_valid;
                if (state.data_skipped) {
                    if (storage->skipped.empty())
                        storage->skipped.resize(count);
                    storage->skipped[i] = true;
                } else if constexpr (!std::is_same_v<T, std::nullptr_t>) {
                    if (!state.is_valid)
                        continue;
                    auto v = reader_.Value<T>(row_);
                    if (own) {
                        if constexpr (std::is_same_v<T, Json>) {
                            const auto bytes = std::string_view(v);
                            v = Json(simdjson::padded_string(bytes.data(),
                                                             bytes.size()));
                        } else if constexpr (std::is_same_v<T,
                                                            std::string_view>) {
                            v = storage->backing[i] = v;
                        } else if constexpr (std::is_same_v<T, ArrayView>) {
                            auto& a = storage->backing[i];
                            v.output_data(a);
                            v = ArrayView(const_cast<char*>(a.data()),
                                          a.length(),
                                          a.byte_size(),
                                          a.get_element_type(),
                                          a.get_offsets_data());
                        } else if constexpr (std::is_same_v<T,
                                                            ArrayValueView>) {
                            auto& a = storage->backing[i];
                            a = ArrayValue(v.output_data(), v.type());
                            v = a.View();
                        } else if constexpr (std::is_same_v<T,
                                                            VectorArrayView>) {
                            v = v.CopyTo(storage->backing[i]);
                        }
                    }
                    storage->values[i] = std::move(v);
                }
            }
            ValueView values;
            if constexpr (!std::is_same_v<T, std::nullptr_t>) {
                values = {
                    GetTargetType(), storage->values.data(), 0, sizeof(T)};
            }
            return OwnedTakeData{
                values,
                ValidityView::FromExpanded(
                    storage->valid.empty() ? nullptr : storage->valid.data()),
                storage,
                count,
                ValidityView::FromExpanded(storage->skipped.empty()
                                               ? nullptr
                                               : storage->skipped.data())};
        };
        switch (GetTargetType()) {
            case TargetType::None:
                return collect.template operator()<std::nullptr_t>();
            case TargetType::Bool:
                return collect.template operator()<bool>();
            case TargetType::Int8:
                return collect.template operator()<int8_t>();
            case TargetType::Int16:
                return collect.template operator()<int16_t>();
            case TargetType::Int32:
                return collect.template operator()<int32_t>();
            case TargetType::Int64:
                return collect.template operator()<int64_t>();
            case TargetType::Float:
                return collect.template operator()<float>();
            case TargetType::Double:
                return collect.template operator()<double>();
            case TargetType::StringView:
                return collect.template operator()<std::string_view>();
            case TargetType::Json:
                return collect.template operator()<Json>();
            case TargetType::ArrayView:
                return collect.template operator()<ArrayView>();
            case TargetType::ArrayValueView:
                return collect.template operator()<ArrayValueView>();
            case TargetType::VectorArrayView:
                return collect.template operator()<VectorArrayView>();
            default:
                ThrowInfo(Unsupported, "unsupported growing Take target");
        }
    }

    mutable Reader reader_;
    TakeOptions options_;
    DataType type_;
    bool nullable_;
    std::unique_ptr<bool[]> cached_validity_;
    mutable int64_t row_ = 0;
    mutable int64_t filter_cell_ = -1;
    mutable bool skipped_ = false;
    mutable OwnedTakeData owned_;
    OwnedTakeData batch_;
    int64_t next_ = 0;
};

GrowingColumn::TakeResultPtr
GrowingColumn::Take(OpContext*, TakeOptions options) const {
    return Supports(options.target_type)
               ? std::make_unique<Result>(*this, std::move(options))
               : nullptr;
}

void
GrowingColumn::InitGetter(OpContext*,
                          GetterPinPolicy policy,
                          AnyGetter getter) const {
    std::visit(
        [&](auto* out) {
            using G = std::remove_pointer_t<decltype(out)>;
            using T = typename G::Value;
            AssertInfo(Supports(TargetTypeOf<T>()),
                       "unsupported getter for growing field {}",
                       field_.get_id().get());
            auto get = [reader = Reader(*this, TargetTypeOf<T>())](
                           int64_t row) mutable -> std::optional<T> {
                reader.Select(row);
                const auto* valid = reader.Validity(row);
                if (valid && !*valid)
                    return std::nullopt;
                return reader.template Value<T>(row);
            };
            if (policy != GetterPinPolicy::Transient) {
                *out = G(std::in_place_index<0>, std::move(get));
            } else {
                *out = G(std::in_place_index<1>,
                         [get = std::move(get)](int64_t row) mutable {
                             return OwnGetterValue<T>(get(row));
                         });
            }
        },
        getter);
}

void
GrowingColumn::ReadArrayLengths(OpContext*,
                                const ArrayLengthRows& rows,
                                const ArrayLengthConsumer& consume) const {
    AssertInfo(field_.get_data_type() == DataType::ARRAY,
               "expected a growing ARRAY column");
    // Length is part of the already-stored row view; no payload is materialized.
    Reader reader(*this, TargetType::None);
    const auto* range = std::get_if<RowRange>(&rows);
    const auto* offsets = std::get_if<OffsetView>(&rows);
    const auto count = range ? range->count : offsets->size;
    AssertInfo(count >= 0 &&
                   (range ? range->start >= 0 && range->start <= reader.rows &&
                                count <= reader.rows - range->start
                          : !count || offsets->data),
               "invalid growing ARRAY length input");
    std::array<int64_t, 1024> lengths;
    std::array<bool, 1024> valid;
    const auto validity = IsNullable()
                              ? ValidityView::FromExpanded(valid.data())
                              : ValidityView{};
    for (int64_t i = 0; i < count;) {
        const auto n = std::min<int64_t>(count - i, lengths.size());
        for (int64_t j = 0; j < n; ++j) {
            const auto row =
                range ? range->start + i + j : offsets->AtUnchecked(i + j);
            reader.Select(row);
            const auto* row_valid = reader.Validity(row);
            valid[j] = !row_valid || *row_valid;
            lengths[j] = !valid[j] ? 0
                         : field_.is_native_list_array()
                             ? int64_t(reader.Value<ArrayValueView>(row).size())
                             : reader.Value<ArrayView>(row).length();
        }
        consume({i, n, lengths.data(), validity});
        i += n;
    }
}

bool
GrowingColumn::CellsLoaded(const int64_t* offsets, int64_t count) const {
    const auto rows = static_cast<int64_t>(NumRows());
    return count >= 0 &&
           (count == 0 ||
            (offsets &&
             std::all_of(offsets, offsets + count, [rows](int64_t row) {
                 return row >= 0 && row < rows;
             })));
}

}  // namespace milvus::segcore
