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
#include <cstddef>
#include <memory>
#include <numeric>
#include <optional>
#include <string>
#include <tuple>
#include <type_traits>
#include <unordered_map>
#include <utility>
#include <variant>
#include <vector>

#include <folly/Portability.h>
#include <folly/ScopeGuard.h>

#include "flat_hash_map/flat_hash_map.hpp"

#include "mmap/CellPrefetchWindow.h"
#include "mmap/ChunkedColumnFilter.h"
#include "mmap/ChunkedColumn.h"

namespace milvus {
namespace detail {

using RawTakeCellPin = std::function<PinWrapper<Chunk*>(int64_t)>;
using RawTakeCellRead = std::function<Chunk*(int64_t)>;

struct OwnedTakeStorage {
    std::vector<int8_t> int8_values;
    std::vector<int16_t> int16_values;
    std::vector<int32_t> int32_values;
    std::vector<int64_t> int64_values;
    std::vector<float> float_values;
    std::vector<double> double_values;
    FixedVector<bool> bool_values;

    std::vector<std::string> strings;
    std::vector<std::string_view> string_views;
    std::vector<Json> json_values;
    std::vector<Array> arrays;
    std::vector<ArrayView> array_views;
    std::vector<ArrayValue> array_values;
    std::vector<ArrayValueView> array_value_views;
    std::vector<VectorArray> vector_arrays;
    std::vector<VectorArrayView> vector_array_views;
    FixedVector<bool> validity;
    FixedVector<bool> data_skipped;
};

struct RawTakeLocation {
    int64_t source_cell_id = -1;
    size_t cell_offset = 0;
};

struct RawTakeLocations {
    std::vector<int64_t> cell_indices;
    std::vector<int64_t> cell_offsets;
};

struct RawTakeBatch : RawTakeLocations {
    struct Cell {
        int64_t source_cell_id;
        Chunk* chunk = nullptr;
    };
    std::vector<Cell> cells;
};

template <bool HasCandidateMask, TakePinPolicy PinPolicy>
class RawTakeResult final : public ColumnInterface::TakeResult {
 public:
    using CellAccess = std::conditional_t<PinPolicy == TakePinPolicy::Batch,
                                          RawTakeCellRead,
                                          RawTakeCellPin>;
    using Batch = std::conditional_t<PinPolicy == TakePinPolicy::Batch,
                                     RawTakeBatch,
                                     RawTakeLocations>;

    RawTakeResult(std::shared_ptr<const RawColumnPlanner> planner,
                  OffsetView offsets,
                  ColumnFilterPtr filter,
                  DataType data_type,
                  ColumnInterface::TargetType target_type,
                  bool nullable,
                  const TargetBitmapView* candidate_mask)
        : planner_(std::move(planner)),
          data_type_(data_type),
          target_type_(target_type),
          nullable_(nullable),
          offsets_(offsets),
          filter_(std::move(filter)),
          candidate_mask_(candidate_mask) {
        AssertInfo(planner_ != nullptr, "raw take planner is null");
    }

    int64_t
    Size() const override {
        return offsets_.size;
    }

    ColumnInterface::TargetType
    GetTargetType() const override {
        return target_type_;
    }

    bool
    NextBatch(TakeBatch* output) override {
        AssertInfo(output != nullptr, "take batch output is null");
        *output = {};
        if (next_position_ == Size()) {
            if constexpr (PinPolicy == TakePinPolicy::CurrentCell) {
                ResetBorrowedPin();
            }
            return false;
        }
        if (owned_ != nullptr) {
            output->values = owned_data_.values;
            output->values.offset += next_position_;
            output->validity = owned_data_.validity.Subview(next_position_);
            output->data_skipped =
                owned_data_.data_skipped.Subview(next_position_);
            output->size = Size() - next_position_;
            next_position_ = Size();
            return true;
        }

        const auto begin = next_position_;
        auto end = Size();
        // Find a run without touching masked offsets or pinning its successor.
        if constexpr (PinPolicy == TakePinPolicy::CurrentCell) {
            for (auto i = begin; i < end; ++i) {
                if constexpr (HasCandidateMask) {
                    if (!(*candidate_mask_)[i]) {
                        continue;
                    }
                }
                ResolveLocation(i);
                for (auto j = i + 1; j < end; ++j) {
                    if constexpr (HasCandidateMask) {
                        if (!(*candidate_mask_)[j]) {
                            continue;
                        }
                    }
                    const auto offset = offsets_.AtUnchecked(j);
                    if (offset < cached_cell_start_ ||
                        offset >= cached_cell_end_) {
                        end = j;
                        break;
                    }
                }
                break;
            }
        }

        view_validity_.clear();
        view_skipped_.clear();
        if (nullable_) {
            view_validity_.reserve(end - begin);
        }
        if (filter_ != nullptr) {
            view_skipped_.reserve(end - begin);
        }
        const auto fill = [&]<typename View>() {
            using Values = std::vector<View>;
            if (!std::holds_alternative<Values>(view_values_)) {
                view_values_.template emplace<Values>();
            }
            auto& values = std::get<Values>(view_values_);
            values.clear();
            const bool plain_arrays = std::is_same_v<View, ArrayView> &&
                                      !HasCandidateMask && filter_ == nullptr;
            if (plain_arrays) {
                if constexpr (PinPolicy == TakePinPolicy::Batch) {
                    values.reserve(end - begin);
                }
            } else {
                // Masked and skipped positions retain their slots.
                values.resize(end - begin);
            }
            const auto local_at = [&](int64_t i) {
                if constexpr (PinPolicy == TakePinPolicy::Batch) {
                    return batch_->cell_offsets[i];
                } else {
                    return offsets_.AtUnchecked(i) - cached_cell_start_;
                }
            };
            auto append_empty = [&] {
                if (nullable_) {
                    view_validity_.emplace_back(false);
                }
                if (filter_ != nullptr) {
                    view_skipped_.emplace_back(false);
                }
            };
            auto position = begin;
            while (position < end) {
                if constexpr (HasCandidateMask) {
                    if (!(*candidate_mask_)[position]) {
                        append_empty();
                        ++position;
                        continue;
                    }
                }
                const auto location = ResolveLocation(position);
                auto stop = end;
                if constexpr (PinPolicy == TakePinPolicy::Batch) {
                    for (auto j = position + 1; j < end; ++j) {
                        if constexpr (HasCandidateMask) {
                            if (!(*candidate_mask_)[j]) {
                                continue;
                            }
                        }
                        if (batch_->cell_indices[j] !=
                            batch_->cell_indices[position]) {
                            stop = j;
                            break;
                        }
                    }
                }
                if constexpr (PinPolicy == TakePinPolicy::CurrentCell) {
                    if (current_cell_id_ != location.source_cell_id) {
                        ResetBorrowedPin();
                    }
                }
                const bool preloaded_skip =
                    filter_ != nullptr &&
                    filter_->Source() ==
                        ColumnFilter::MetricsSource::PreloadedStatistics &&
                    ShouldSkipFilteredCell(location.source_cell_id);
                Chunk* chunk = nullptr;
                if (!preloaded_skip ||
                    (nullable_ && filter_->SkippedValidityRequired())) {
                    if constexpr (PinPolicy == TakePinPolicy::Batch) {
                        chunk =
                            batch_->cells[batch_->cell_indices[position]].chunk;
                    } else {
                        chunk =
                            BorrowCell(position, location.source_cell_id, stop);
                    }
                    AssertInfo(chunk != nullptr,
                               "take batch source Cell is null");
                }
                const bool skipped =
                    preloaded_skip ||
                    (filter_ != nullptr &&
                     filter_->Source() ==
                         ColumnFilter::MetricsSource::LoadedPayload &&
                     ShouldSkipFilteredCell(location.source_cell_id));
                // Resolve the physical representation once per run, never through
                // Get(i). The inner loop only gathers descriptors and validity.
                const char* string_data = nullptr;
                const uint32_t* string_offsets = nullptr;
                ArrayChunk* arrays = nullptr;
                ColumnarArrayChunk* native_arrays = nullptr;
                VectorArrayChunk* vector_arrays = nullptr;
                if (!skipped) {
                    if constexpr (std::is_same_v<View, std::string_view> ||
                                  std::is_same_v<View, Json>) {
                        auto* strings = static_cast<StringChunk*>(chunk);
                        string_data = strings->RawData();
                        string_offsets = strings->Offsets();
                    } else if constexpr (std::is_same_v<View, ArrayView>) {
                        arrays = dynamic_cast<ArrayChunk*>(chunk);
                        AssertInfo(arrays != nullptr,
                                   "take batch requires legacy ARRAY storage");
                    } else if constexpr (std::is_same_v<View,
                                                        VectorArrayView>) {
                        vector_arrays = dynamic_cast<VectorArrayChunk*>(chunk);
                        AssertInfo(vector_arrays != nullptr,
                                   "take batch requires VECTOR_ARRAY storage");
                    } else {
                        native_arrays =
                            dynamic_cast<ColumnarArrayChunk*>(chunk);
                        AssertInfo(native_arrays != nullptr,
                                   "take batch requires native ARRAY storage");
                    }
                }
                if constexpr (std::is_same_v<View, ArrayView> &&
                              !HasCandidateMask) {
                    if (plain_arrays) {
                        // One CurrentCell run is already a whole output batch.
                        // Batch instead appends runs directly to its one list.
                        if constexpr (PinPolicy == TakePinPolicy::CurrentCell &&
                                      !HasCandidateMask) {
                            local_offsets_.resize(stop - position);
                            for (auto i = position; i < stop; ++i) {
                                local_offsets_[i - position] = local_at(i);
                            }
                            auto views = arrays->ViewsByOffsets(local_offsets_);
                            values = std::move(views.first);
                            view_validity_ = std::move(views.second);
                            break;
                        }
                        const auto valid = arrays->Validity();
                        if (nullable_) {
                            for (; position < stop; ++position) {
                                const auto row = local_at(position);
                                const bool present = !valid || valid[row];
                                view_validity_.emplace_back(present);
                                if (present) {
                                    values.emplace_back(arrays->View(row));
                                } else {
                                    values.emplace_back();
                                }
                            }
                        } else {
                            for (; position < stop; ++position) {
                                values.emplace_back(
                                    arrays->View(local_at(position)));
                            }
                        }
                        continue;
                    }
                }
                if constexpr (std::is_same_v<View, std::string_view> &&
                              !HasCandidateMask) {
                    if (!nullable_ && filter_ == nullptr) {
                        // Plain strings need only descriptors, not per-row
                        // validity or skip handling.
                        for (; position < stop; ++position) {
                            const auto local = local_at(position);
                            values[position - begin] = std::string_view(
                                string_data + string_offsets[local],
                                string_offsets[local + 1] -
                                    string_offsets[local]);
                        }
                        continue;
                    }
                }
                const auto validity =
                    chunk != nullptr ? chunk->Validity() : ValidityView{};
                for (; position < stop; ++position) {
                    if constexpr (HasCandidateMask) {
                        if (!(*candidate_mask_)[position]) {
                            append_empty();
                            continue;
                        }
                    }
                    const auto local = local_at(position);
                    const bool valid = !validity || validity[local];
                    if (nullable_) {
                        view_validity_.emplace_back(valid);
                    }
                    if (filter_ != nullptr) {
                        view_skipped_.emplace_back(skipped);
                    }
                    if (!valid || skipped) {
                        continue;
                    } else if constexpr (std::is_same_v<View,
                                                        std::string_view> ||
                                         std::is_same_v<View, Json>) {
                        values[position - begin] = View(std::string_view(
                            string_data + string_offsets[local],
                            string_offsets[local + 1] - string_offsets[local]));
                    } else if constexpr (std::is_same_v<View, ArrayView>) {
                        values[position - begin] = arrays->View(local);
                    } else if constexpr (std::is_same_v<View,
                                                        VectorArrayView>) {
                        values[position - begin] = vector_arrays->View(local);
                    } else {
                        values[position - begin] =
                            native_arrays->template View<ArrayValueView>(local);
                    }
                }
            }
            output->values = {target_type_, values.data(), 0, sizeof(View)};
        };
        switch (target_type_) {
            case TargetType::StringView:
                fill.template operator()<std::string_view>();
                break;
            case TargetType::Json:
                fill.template operator()<Json>();
                break;
            case TargetType::ArrayView:
                fill.template operator()<ArrayView>();
                break;
            case TargetType::ArrayValueView:
                fill.template operator()<ArrayValueView>();
                break;
            case TargetType::VectorArrayView:
                fill.template operator()<VectorArrayView>();
                break;
            default:
                ThrowInfo(
                    ErrorCode::NotImplemented,
                    "batched View access is unavailable for take target {}",
                    static_cast<int>(target_type_));
        }
        output->validity =
            view_validity_.empty()
                ? ValidityView{}
                : ValidityView::FromExpanded(view_validity_.data());
        output->data_skipped =
            view_skipped_.empty()
                ? ValidityView{}
                : ValidityView::FromExpanded(view_skipped_.data());
        output->size = end - begin;
        next_position_ = end;
        return true;
    }

    DataType
    GetDataType() const override {
        return data_type_;
    }

    std::vector<int64_t>
    PlanBatch() {
        auto& batch = batch_.emplace();
        if constexpr (!HasCandidateMask) {
            std::tie(batch.cell_indices, batch.cell_offsets) =
                planner_->LocateBatch(offsets_);
        } else {
            batch.cell_indices.resize(Size(), -1);
            batch.cell_offsets.resize(Size());
            for (int64_t i = 0; i < Size(); ++i) {
                if ((*candidate_mask_)[i]) {
                    const auto location =
                        planner_->Locate(offsets_.AtUnchecked(i));
                    batch.cell_indices[i] = location.cell_id;
                    batch.cell_offsets[i] = location.cell_offset;
                }
            }
        }
        std::vector<int64_t> pin_cell_ids;
        ska::flat_hash_map<int64_t, int64_t> cell_indices;
        const auto max_cells = std::min(Size(), planner_->NumCells());
        pin_cell_ids.reserve(max_cells);
        cell_indices.reserve(max_cells);
        batch.cells.reserve(max_cells);
        int64_t last_cell = -1;
        int64_t last_index = -1;
        // Reuse the planner's Cell IDs as request-local indices for direct reads.
        for (auto& cell_index : batch.cell_indices) {
            const auto cell_id = cell_index;
            if (cell_id == -1) {
                continue;
            }
            if (cell_id == last_cell) {
                cell_index = last_index;
                continue;
            }
            last_cell = cell_id;
            const auto [it, inserted] =
                cell_indices.emplace(cell_id, batch.cells.size());
            cell_index = last_index = it->second;
            if (!inserted) {
                continue;
            }
            batch.cells.push_back({cell_id});
            const auto skipped =
                !nullable_ && filter_ != nullptr &&
                filter_->Source() ==
                    ColumnFilter::MetricsSource::PreloadedStatistics &&
                ShouldSkipFilteredCell(cell_id);
            if (!skipped) {
                pin_cell_ids.push_back(cell_id);
            }
        }
        // All offsets have been resolved into cell_indices / cell_offsets.
        offsets_.data = nullptr;
        return pin_cell_ids;
    }

    void
    EnablePrefetch(const ChunkStorage& column, OpContext* ctx, uint64_t group) {
        window_ = MakeCellPrefetchWindow(
            column, ctx, group, Size(), [this](int64_t pos) -> int64_t {
                if constexpr (HasCandidateMask) {
                    if (!(*candidate_mask_)[pos])
                        return -1;
                }
                const auto offset = offsets_.AtUnchecked(pos);
                const auto id =
                    offset >= cached_cell_start_ && offset < cached_cell_end_
                        ? cached_location_.source_cell_id
                        : planner_->Locate(offset).cell_id;
                if (!checking_validity_ && filter_ &&
                    filter_->Source() ==
                        ColumnFilter::MetricsSource::PreloadedStatistics &&
                    (!nullable_ || !filter_->SkippedValidityRequired()) &&
                    ShouldSkipFilteredCell(id))
                    return -1;
                return id;
            });
    }

    void
    SetCellAccess(CellAccess access_cell) {
        access_cell_ = std::move(access_cell);
        if constexpr (PinPolicy == TakePinPolicy::Batch) {
            for (auto& cell : batch_->cells) {
                if (!nullable_ && filter_ != nullptr &&
                    filter_->Source() ==
                        ColumnFilter::MetricsSource::PreloadedStatistics &&
                    ShouldSkipFilteredCell(cell.source_cell_id)) {
                    continue;
                }
                cell.chunk = access_cell_(cell.source_cell_id);
                AssertInfo(cell.chunk != nullptr,
                           "raw take pinned null cell {}",
                           cell.source_cell_id);
            }
        }
    }

 protected:
    ColumnInterface::TakeItemState
    PrepareItem(int64_t index, bool read_data) const override {
        if constexpr (HasCandidateMask) {
            AssertInfo((*candidate_mask_)[index],
                       "Take position {} was excluded by the candidate mask",
                       index);
        }
        if (owned_ != nullptr) {
            return {!owned_data_.validity || owned_data_.validity[index],
                    read_data && owned_data_.data_skipped &&
                        owned_data_.data_skipped[index]};
        }
        if (!read_data) {
            // Validity ignores data filters, but nullable rows still need pins.
            if (!nullable_) {
                ResolveLocation(index);
                return {true, false};
            }
            // Planning happens synchronously in ResolveBorrowed. An IsValid
            // lookup needs the next cell's validity regardless of data skips.
            checking_validity_ = true;
            auto reset = folly::makeGuard([&] { checking_validity_ = false; });
            const auto [chunk, cell_offset] = ResolveBorrowed(index);
            return {chunk->isValid(cell_offset), false};
        }
        if (!nullable_ && filter_ == nullptr) {
            return {true, false};
        }
        const auto& location = ResolveLocation(index);
        const auto preloaded_skip =
            filter_ != nullptr &&
            filter_->Source() ==
                ColumnFilter::MetricsSource::PreloadedStatistics &&
            ShouldSkipFilteredCell(location.source_cell_id);
        if (preloaded_skip &&
            (!nullable_ || !filter_->SkippedValidityRequired())) {
            return {true, true};
        }
        const auto [chunk, cell_offset] = ResolveBorrowed(index);
        const auto valid = !nullable_ || chunk->isValid(cell_offset);
        if (filter_ == nullptr) {
            return {valid, false};
        }
        if (preloaded_skip) {
            return {valid, true};
        }
        if (filter_->Source() != ColumnFilter::MetricsSource::LoadedPayload) {
            return {valid, false};
        }
        return {valid, ShouldSkipFilteredCell(location.source_cell_id)};
    }

 public:
    bool
    IsOwned() const override {
        return owned_ != nullptr;
    }

    ColumnInterface::OwnedTakeData
    GetOwn() const override {
        if (owned_ != nullptr) {
            return owned_data_;
        }

        auto owner = std::make_shared<OwnedTakeStorage>();
        if (nullable_) {
            owner->validity.resize(Size());
        }
        ColumnInterface::ValueView values;
        values.offset = 0;

        auto visit_values = [this, &owner](auto&& fn) {
            VisitGrouped([&](int64_t index) {
                const auto state = PrepareItem(index, /*read_data=*/true);
                if (nullable_) {
                    owner->validity[index] = state.is_valid;
                }
                if (state.data_skipped) {
                    // Filtering is decided and cached at Cell granularity.
                    // Expand it to the logical offset order only when an
                    // owned result actually contains a skipped position.
                    if (owner->data_skipped.empty()) {
                        owner->data_skipped.resize(Size());
                    }
                    owner->data_skipped[index] = true;
                    return;
                }
                const auto [chunk, chunk_offset] = ResolveBorrowed(index);
                fn(index, chunk, chunk_offset, state.is_valid);
            });
        };

        auto fill_primitive = [this, &visit_values]<typename T>(
                                  std::vector<T>& output) {
            output.resize(Size());
            visit_values(
                [&](int64_t index, Chunk* chunk, size_t chunk_offset, bool) {
                    output[index] = *static_cast<const T*>(
                        static_cast<const void*>(chunk->ValueAt(chunk_offset)));
                });
        };

        switch (target_type_ == TargetType::None ? DataType::NONE
                                                 : data_type_) {
            case DataType::NONE:
                VisitGrouped([&](int64_t index) {
                    const auto valid = PrepareItem(index, false).is_valid;
                    if (nullable_) {
                        owner->validity[index] = valid;
                    }
                });
                break;
            case DataType::INT8:
                fill_primitive(owner->int8_values);
                values.data = owner->int8_values.data();
                values.byte_width = sizeof(int8_t);
                break;
            case DataType::INT16:
                fill_primitive(owner->int16_values);
                values.data = owner->int16_values.data();
                values.byte_width = sizeof(int16_t);
                break;
            case DataType::INT32:
                fill_primitive(owner->int32_values);
                values.data = owner->int32_values.data();
                values.byte_width = sizeof(int32_t);
                break;
            case DataType::INT64:
            case DataType::TIMESTAMPTZ:
                fill_primitive(owner->int64_values);
                values.data = owner->int64_values.data();
                values.byte_width = sizeof(int64_t);
                break;
            case DataType::FLOAT:
                fill_primitive(owner->float_values);
                values.data = owner->float_values.data();
                values.byte_width = sizeof(float);
                break;
            case DataType::DOUBLE:
                fill_primitive(owner->double_values);
                values.data = owner->double_values.data();
                values.byte_width = sizeof(double);
                break;
            case DataType::BOOL:
                owner->bool_values.resize(Size());
                visit_values([&](int64_t index,
                                 Chunk* chunk,
                                 size_t chunk_offset,
                                 bool) {
                    owner->bool_values[index] = *static_cast<const bool*>(
                        static_cast<const void*>(chunk->ValueAt(chunk_offset)));
                });
                values.data = owner->bool_values.data();
                values.byte_width = sizeof(bool);
                break;
            case DataType::STRING:
            case DataType::VARCHAR:
            case DataType::TEXT:
            case DataType::GEOMETRY:
                owner->strings.resize(Size());
                visit_values([&](int64_t index,
                                 Chunk* chunk,
                                 size_t chunk_offset,
                                 bool valid) {
                    if (valid) {
                        owner->strings[index] =
                            static_cast<StringChunk*>(chunk)->operator[](
                                chunk_offset);
                    }
                });
                owner->string_views.resize(Size());
                for (int64_t i = 0; i < Size(); ++i) {
                    owner->string_views[i] = owner->strings[i];
                }
                values.data = owner->string_views.data();
                values.byte_width = sizeof(std::string_view);
                break;
            case DataType::JSON:
                owner->json_values.resize(Size());
                visit_values([&](int64_t index,
                                 Chunk* chunk,
                                 size_t chunk_offset,
                                 bool valid) {
                    if (!valid) {
                        return;
                    }
                    const auto view =
                        static_cast<StringChunk*>(chunk)->operator[](
                            chunk_offset);
                    owner->json_values[index] =
                        Json(simdjson::padded_string(view.data(), view.size()));
                });
                values.data = owner->json_values.data();
                values.byte_width = sizeof(Json);
                break;
            case DataType::ARRAY:
                if (target_type_ == TargetType::ArrayValueView) {
                    owner->array_values.resize(Size());
                    owner->array_value_views.resize(Size());
                    visit_values([&](int64_t index,
                                     Chunk*,
                                     size_t chunk_offset,
                                     bool valid) {
                        if (!valid) {
                            return;
                        }
                        auto* array_chunk =
                            ResolveData<ColumnarArrayChunk>(index).first;
                        auto view = array_chunk->template View<ArrayValueView>(
                            chunk_offset);
                        owner->array_values[index] =
                            ArrayValue(view.output_data(), view.type());
                        owner->array_value_views[index] =
                            owner->array_values[index].View();
                    });
                    values.data = owner->array_value_views.data();
                    values.byte_width = sizeof(ArrayValueView);
                } else {
                    owner->arrays.resize(Size());
                    owner->array_views.resize(Size());
                    visit_values([&](int64_t index,
                                     Chunk*,
                                     size_t chunk_offset,
                                     bool valid) {
                        if (!valid) {
                            return;
                        }
                        auto* array_chunk =
                            ResolveData<ArrayChunk>(index).first;
                        array_chunk->View(chunk_offset)
                            .output_data(owner->arrays[index]);
                        auto& array = owner->arrays[index];
                        owner->array_views[index] =
                            ArrayView(const_cast<char*>(array.data()),
                                      array.length(),
                                      array.byte_size(),
                                      array.get_element_type(),
                                      array.get_offsets_data());
                    });
                    values.data = owner->array_views.data();
                    values.byte_width = sizeof(ArrayView);
                }
                break;
            case DataType::VECTOR_ARRAY:
                owner->vector_arrays.resize(Size());
                owner->vector_array_views.resize(Size());
                visit_values([&](int64_t i, Chunk*, size_t offset, bool valid) {
                    if (valid) {
                        auto* arrays = ResolveData<VectorArrayChunk>(i).first;
                        owner->vector_array_views[i] =
                            arrays->View(offset).CopyTo(
                                owner->vector_arrays[i]);
                    }
                });
                values.data = owner->vector_array_views.data();
                values.byte_width = sizeof(VectorArrayView);
                break;
            default:
                ThrowInfo(ErrorCode::Unsupported,
                          "unsupported raw owned take type {}",
                          data_type_);
        }

        values.target_type = target_type_;

        owned_ = owner;
        owned_data_ = ColumnInterface::OwnedTakeData{
            values,
            owner->validity.empty()
                ? ValidityView{}
                : ValidityView::FromExpanded(owner->validity.data()),
            owner,
            Size(),
            owner->data_skipped.empty()
                ? ValidityView{}
                : ValidityView::FromExpanded(owner->data_skipped.data())};
        ResetBorrowedPin();
        return owned_data_;
    }

 protected:
    const void*
    FixedValueAt(int64_t index, TakeItemState& state) const override {
        if (!PrepareValue(index, state)) {
            return nullptr;
        }
        if (owned_ != nullptr) {
            return static_cast<const char*>(owned_data_.values.data) +
                   (owned_data_.values.offset + index) *
                       owned_data_.values.byte_width;
        }
        const auto [chunk, offset] = ResolveBorrowed(index);
        return chunk->ValueAt(offset);
    }

    std::string_view
    StringViewAt(int64_t index, TakeItemState& state) const override {
        if (!PrepareValue(index, state)) {
            return {};
        }
        if (owned_ != nullptr) {
            return owned_data_.values.data_as<std::string_view>()[index];
        }
        const auto [chunk, offset] = ResolveBorrowed(index);
        return static_cast<StringChunk*>(chunk)->operator[](offset);
    }

    std::string_view
    JsonViewAt(int64_t index, TakeItemState& state) const override {
        if (!PrepareValue(index, state)) {
            return {};
        }
        if (owned_ != nullptr) {
            return owned_data_.values.data_as<Json>()[index].data();
        }
        const auto [chunk, offset] = ResolveBorrowed(index);
        return static_cast<StringChunk*>(chunk)->operator[](offset);
    }

    ArrayView
    ArrayAt(int64_t index, TakeItemState& state) const override {
        if (!PrepareValue(index, state)) {
            return {};
        }
        if (owned_ != nullptr) {
            return owned_data_.values.data_as<ArrayView>()[index];
        }
        const auto [array_chunk, offset] = ResolveData<ArrayChunk>(index);
        return array_chunk->View(offset);
    }

    ArrayValueView
    ArrayValueAt(int64_t index, TakeItemState& state) const override {
        if (!PrepareValue(index, state)) {
            return {};
        }
        if (owned_ != nullptr) {
            return owned_data_.values.data_as<ArrayValueView>()[index];
        }
        const auto [array_chunk, offset] =
            ResolveData<ColumnarArrayChunk>(index);
        return array_chunk->template View<ArrayValueView>(offset);
    }

    VectorArrayView
    VectorArrayAt(int64_t index, TakeItemState& state) const override {
        if (!PrepareValue(index, state)) {
            return {};
        }
        if (owned_ != nullptr) {
            return owned_data_.values.data_as<VectorArrayView>()[index];
        }
        const auto [chunk, offset] = ResolveData<VectorArrayChunk>(index);
        return chunk->View(offset);
    }

 private:
    bool
    PrepareValue(int64_t index, TakeItemState& state) const {
        if constexpr (!HasCandidateMask) {
            if (!nullable_ && filter_ == nullptr) {
                state = {};
                return true;
            }
        }
        return TakeResult::PrepareValue(index, state);
    }

    struct CellGroup {
        int64_t cell_id;
        std::vector<int64_t> positions;
    };

    Chunk*
    BorrowCell(int64_t position, int64_t cell_id, int64_t end) const {
        if (current_chunk_ == nullptr || current_cell_id_ != cell_id) {
            return LoadCell(position, cell_id, end);
        }
        if (window_) {
            window_->AdvanceRun(end);
        }
        return current_chunk_;
    }

    // Keep Cell-switch setup off the per-row resolver's stack frame.
    FOLLY_NOINLINE Chunk*
    LoadCell(int64_t position, int64_t cell_id, int64_t end) const {
        Chunk* chunk;
        {
            ResetBorrowedPin();
            auto next = window_ ? window_->PinRun(position, cell_id, end)
                                : access_cell_(cell_id);
            chunk = next.get();
            current_pin_.emplace(std::move(next));
        }
        AssertInfo(chunk != nullptr, "raw take pinned null cell {}", cell_id);
        current_cell_id_ = cell_id;
        current_chunk_ = chunk;
        return chunk;
    }

    std::pair<Chunk*, size_t>
    ResolveBorrowed(int64_t index) const {
        if constexpr (PinPolicy == TakePinPolicy::Batch) {
            return {batch_->cells[batch_->cell_indices[index]].chunk,
                    static_cast<size_t>(batch_->cell_offsets[index])};
        } else {
            const auto& location = ResolveLocation(index);
            return {BorrowCell(index, location.source_cell_id, index + 1),
                    location.cell_offset};
        }
    }

    template <typename T>
    std::pair<T*, size_t>
    ResolveData(int64_t index) const {
        const auto cast_chunk = [this](Chunk* chunk) {
            auto* data = dynamic_cast<T*>(chunk);
            AssertInfo(data != nullptr,
                       "raw Cell representation does not match target {}",
                       static_cast<int>(target_type_));
            return data;
        };
        const auto [chunk, offset] = ResolveBorrowed(index);
        if constexpr (PinPolicy == TakePinPolicy::Batch) {
            if (current_chunk_ != chunk) {
                current_chunk_ = chunk;
                current_data_ = nullptr;
            }
        }
        if (current_data_ == nullptr) {
            current_data_ = cast_chunk(chunk);
        }
        return {static_cast<T*>(current_data_), offset};
    }

    RawTakeLocation
    ResolveLocation(int64_t index) const {
        if constexpr (PinPolicy == TakePinPolicy::Batch) {
            return {batch_->cells[batch_->cell_indices[index]].source_cell_id,
                    static_cast<size_t>(batch_->cell_offsets[index])};
        } else {
            if (cached_location_index_ == index) {
                return cached_location_;
            }
            const auto offset = offsets_.AtUnchecked(index);
            // Cell boundaries are immutable in this generation; reusing them
            // avoids a planner search per row without extending a source pin.
            if (offset >= cached_cell_start_ && offset < cached_cell_end_) {
                cached_location_.cell_offset = offset - cached_cell_start_;
            } else {
                const auto location = planner_->Locate(offset);
                cached_location_ = {location.cell_id,
                                    static_cast<size_t>(location.cell_offset)};
                cached_cell_start_ = offset - location.cell_offset;
                cached_cell_end_ =
                    cached_cell_start_ + planner_->CellRows(location.cell_id);
            }
            cached_location_index_ = index;
            return cached_location_;
        }
    }

    bool
    ShouldSkipFilteredCell(int64_t cell_id) const {
        AssertInfo(filter_ != nullptr, "raw take filter is null");
        if (PinPolicy == TakePinPolicy::CurrentCell &&
            filter_->Source() == ColumnFilter::MetricsSource::LoadedPayload) {
            AssertInfo(current_cell_id_ == cell_id && current_chunk_ != nullptr,
                       "loaded-payload filter Cell {} is not pinned",
                       cell_id);
        }
        if (current_filter_cell_id_ == cell_id &&
            current_filter_skip_.has_value()) {
            return *current_filter_skip_;
        }
        auto it = filter_skip_by_cell_.find(cell_id);
        if (it == filter_skip_by_cell_.end()) {
            // Speculative planning can swallow a predicate failure. Publish
            // only completed decisions so demand can still retry or fail.
            const bool skip = filter_->CanSkipPhysicalCell(cell_id);
            it = filter_skip_by_cell_.emplace(cell_id, skip).first;
        }
        current_filter_cell_id_ = cell_id;
        current_filter_skip_ = it->second;
        return *current_filter_skip_;
    }

    template <typename Fn>
    void
    VisitGrouped(Fn&& fn) const {
        if constexpr (PinPolicy == TakePinPolicy::Batch) {
            for (int64_t position = 0; position < Size(); ++position) {
                if constexpr (HasCandidateMask) {
                    if (!(*candidate_mask_)[position]) {
                        continue;
                    }
                }
                fn(position);
            }
            return;
        }
        std::vector<CellGroup> cell_groups;
        std::unordered_map<int64_t, size_t> cell_to_group;
        const auto max_groups =
            static_cast<size_t>(std::min(Size(), planner_->NumCells()));
        cell_groups.reserve(max_groups);
        cell_to_group.reserve(max_groups);
        for (int64_t position = 0; position < Size(); ++position) {
            if constexpr (HasCandidateMask) {
                if (!(*candidate_mask_)[position]) {
                    continue;
                }
            }
            const auto cell_id = ResolveLocation(position).source_cell_id;
            auto [it, inserted] =
                cell_to_group.emplace(cell_id, cell_groups.size());
            if (inserted) {
                cell_groups.emplace_back(CellGroup{cell_id, {}});
            }
            cell_groups[it->second].positions.emplace_back(position);
        }

        for (const auto& group : cell_groups) {
            for (const auto position : group.positions) {
                fn(position);
            }
        }
    }

    void
    ResetBorrowedPin() const {
        current_pin_.reset();
        current_cell_id_ = -1;
        current_chunk_ = nullptr;
        current_data_ = nullptr;
    }

    std::unique_ptr<CellPrefetchWindow> window_;
    CellAccess access_cell_;
    std::shared_ptr<const RawColumnPlanner> planner_;
    DataType data_type_;
    ColumnInterface::TargetType target_type_;
    bool nullable_;
    OffsetView offsets_;
    ColumnFilterPtr filter_;
    mutable bool checking_validity_{false};
    mutable std::unordered_map<int64_t, bool> filter_skip_by_cell_;
    mutable int64_t current_filter_cell_id_{-1};
    mutable std::optional<bool> current_filter_skip_;
    mutable int64_t cached_location_index_{-1};
    mutable RawTakeLocation cached_location_;
    mutable int64_t cached_cell_start_{0};
    mutable int64_t cached_cell_end_{0};
    std::optional<Batch> batch_;
    mutable std::optional<PinWrapper<Chunk*>> current_pin_;
    mutable int64_t current_cell_id_{-1};
    mutable Chunk* current_chunk_{nullptr};
    mutable std::shared_ptr<OwnedTakeStorage> owned_;
    mutable ColumnInterface::OwnedTakeData owned_data_;
    mutable void* current_data_{nullptr};
    const TargetBitmapView* candidate_mask_;
    int64_t next_position_ = 0;
    [[no_unique_address]] std::conditional_t<
        PinPolicy == TakePinPolicy::CurrentCell && !HasCandidateMask,
        FixedVector<int32_t>,
        std::monostate>
        local_offsets_;
    std::variant<std::vector<std::string_view>,
                 std::vector<Json>,
                 std::vector<ArrayView>,
                 std::vector<ArrayValueView>,
                 std::vector<VectorArrayView>>
        view_values_;
    FixedVector<bool> view_validity_;
    FixedVector<bool> view_skipped_;
};

}  // namespace detail

template <typename Factory>
void
ChunkStorage::DispatchGetter(OpContext* ctx,
                             AnyGetter getter,
                             Factory&& make) const {
    auto locate = [this, ctx, first = int64_t{0}, end = int64_t{-1}](
                      int64_t row) mutable {
        if (end < 0) {
            Prepare(ctx);
            first = num_chunks() ? GetNumRowsUntilChunk(0) : 0;
            end = NumRows();
        }
        AssertInfo(row >= first && row < end,
                   "getter row {} is outside the column",
                   row);
        return GetChunkIDByOffset(row);
    };
    std::visit(
        [&](auto* typed) {
            using T = typename std::remove_pointer_t<decltype(typed)>::Value;
            constexpr auto target = TargetTypeOf<T>();
            const auto type = GetDefaultScanDataType();
            AssertInfo(type && CanReadAsTargetType(*type, target),
                       "unsupported getter target {}",
                       static_cast<int>(target));
            *typed = make.template operator()<T>(locate);
        },
        getter);
}

void
ChunkStorage::InitGetter(OpContext* ctx,
                         GetterPinPolicy policy,
                         AnyGetter getter) const {
    DispatchGetter(ctx, getter, [this, ctx, policy]<typename T>(auto locate) {
        if (policy == GetterPinPolicy::Transient) {
            return Getter<T>(std::in_place_index<1>, [this, ctx](int64_t row) {
                auto take =
                    Take(ctx, {OffsetView::From(&row, 1), TargetTypeOf<T>()});
                AssertInfo(take && take->Size() == 1, "incomplete getter Take");
                return OwnGetterValue<T>(take->template Get<T>(0).value);
            });
        }
        const auto decode = [this, ctx](int64_t start, int64_t rows) {
            std::vector<int64_t> offsets(rows);
            std::iota(offsets.begin(), offsets.end(), start);
            auto take = Take(
                ctx,
                {OffsetView::From(offsets.data(), rows), TargetTypeOf<T>()});
            AssertInfo(take && take->Size() == rows, "incomplete getter Take");
            return take->GetOwn();
        };
        const auto read = [](const OwnedTakeData& data,
                             size_t i) -> std::optional<T> {
            AssertInfo(i < static_cast<size_t>(data.size),
                       "getter row outside decoded data");
            if (data.validity && !data.validity[i]) {
                return std::nullopt;
            }
            const auto& value = data.values.data_as<T>()[i];
            if constexpr (std::is_same_v<T, Json>) {
                // Borrow the padded bytes, don't copy an owning Json.
                return Json(static_cast<std::string_view>(value));
            } else {
                return value;
            }
        };
        return Getter<T>(std::in_place_index<0>,
                         [this,
                          locate,
                          decode,
                          read,
                          chunks = std::unordered_map<size_t, OwnedTakeData>{}](
                             int64_t row) mutable {
                             const auto [id, local] = locate(row);
                             auto it = chunks.find(id);
                             if (it == chunks.end()) {
                                 const auto start = GetNumRowsUntilChunk(id);
                                 auto data = decode(start, chunk_row_nums(id));
                                 it = chunks.emplace(id, std::move(data)).first;
                             }
                             return read(it->second, local);
                         });
    });
}

void
RawColumnBase::InitGetter(OpContext* ctx,
                          GetterPinPolicy policy,
                          AnyGetter getter) const {
    DispatchGetter(ctx, getter, [this, ctx, policy]<typename T>(auto locate) {
        constexpr bool borrowed =
            std::is_same_v<T, Json> || std::is_same_v<T, std::string_view>;
        using ReadChunk =
            std::conditional_t<borrowed, const StringChunk, Chunk>;
        const auto pin_chunk = [this, ctx](size_t id) {
            auto pin = GetChunk(ctx, id);
            if constexpr (borrowed) {
                // Keep the checked pointer and its original pin in one cache entry.
                return std::move(pin).transform<ReadChunk*>(
                    [](const Chunk* chunk) {
                        const auto* strings =
                            dynamic_cast<const StringChunk*>(chunk);
                        AssertInfo(strings, "getter expected a string chunk");
                        return strings;
                    });
            } else {
                return pin;
            }
        };
        const auto read = [](const ReadChunk* chunk,
                             size_t i) -> std::optional<T> {
            AssertInfo(chunk && i < static_cast<size_t>(chunk->RowNums()),
                       "getter row outside pinned data");
            if (!chunk->isValid(i)) {
                return std::nullopt;
            }
            if constexpr (borrowed) {
                return T((*chunk)[i]);
            } else {
                T value;
                std::memcpy(&value, chunk->ValueAt(i), sizeof(value));
                return value;
            }
        };
        if (policy == GetterPinPolicy::Transient ||
            (policy == GetterPinPolicy::Auto && !borrowed)) {
            if constexpr (borrowed) {
                return Getter<T>(
                    std::in_place_index<1>,
                    [locate, pin_chunk, read](int64_t row) mutable {
                        const auto [id, local] = locate(row);
                        auto pin = pin_chunk(id);
                        return OwnGetterValue<T>(read(pin.get(), local));
                    });
            } else {
                auto read_scalar =
                    [this, ctx, locate](
                        int64_t row) mutable -> std::optional<T> {
                    const auto [id, local] = locate(row);
                    auto pin = Span(ctx, id);
                    const milvus::Span<T> span(pin.get());
                    AssertInfo(local < static_cast<size_t>(span.row_count()),
                               "getter row outside span");
                    if (!span.is_valid(local)) {
                        return std::nullopt;
                    }
                    return span[local];
                };
                // A scalar copy can outlive its temporary pin even for Get().
                return policy == GetterPinPolicy::Transient
                           ? Getter<T>(std::in_place_index<1>,
                                       std::move(read_scalar))
                           : Getter<T>(std::in_place_index<0>,
                                       std::move(read_scalar));
            }
        }
        return Getter<T>(
            std::in_place_index<0>,
            [locate,
             pin_chunk,
             read,
             pins = std::unordered_map<size_t, PinWrapper<ReadChunk*>>{}](
                int64_t row) mutable {
                const auto [id, local] = locate(row);
                auto it = pins.find(id);
                if (it == pins.end()) {
                    it = pins.emplace(id, pin_chunk(id)).first;
                }
                return read(it->second.get(), local);
            });
    });
}

RawColumnBase::TakeResultPtr
RawColumnBase::Take(milvus::OpContext* op_ctx, TakeOptions options) const {
    ValidateArrayViewTarget(options.target_type);
    if (options.target_type == TargetType::None) {
        // Data filters do not change field validity. Non-nullable validity
        // needs offset validation but no physical source pin.
        options.filter.reset();
        if (!IsNullable()) {
            options.pin_policy = TakePinPolicy::CurrentCell;
        }
    }
    AssertInfo(options.offsets.size >= 0,
               "take offset count must be non-negative, got {}",
               options.offsets.size);
    AssertInfo(options.offsets.size == 0 || options.offsets.data != nullptr,
               "take offsets are null with count {}",
               options.offsets.size);
    AssertInfo(options.candidate_mask == nullptr ||
                   options.candidate_mask->size() == options.offsets.size,
               "Take candidate mask size does not match offset count {}",
               options.offsets.size);
    if (options.candidate_mask != nullptr && options.candidate_mask->all()) {
        options.candidate_mask = nullptr;
    }
    auto data_type = GetDefaultScanDataType();
    if (!data_type.has_value()) {
        return nullptr;
    }
    const auto target_type = options.target_type;
    AssertInfo(target_type == TargetType::None ||
                   CanReadAsTargetType(*data_type, target_type),
               "take target {} does not match column type {}",
               static_cast<int>(target_type),
               *data_type);
    Planner();
    auto planner = planner_;
    const auto make_result =
        [&]<bool HasCandidateMask, TakePinPolicy PinPolicy>() -> TakeResultPtr {
        using Result = detail::RawTakeResult<HasCandidateMask, PinPolicy>;
        auto result = std::make_unique<Result>(std::move(planner),
                                               options.offsets,
                                               std::move(options.filter),
                                               *data_type,
                                               target_type,
                                               IsNullable(),
                                               options.candidate_mask);
        std::optional<std::vector<int64_t>> batch_cell_ids;
        if constexpr (PinPolicy == TakePinPolicy::Batch) {
            batch_cell_ids.emplace(result->PlanBatch());
        }
        // Retain the generation even for empty/fully pruned requests.
        auto access = MakeTakeCellAccess(
            op_ctx, batch_cell_ids ? &*batch_cell_ids : nullptr);
        auto* access_cell = std::get_if<typename Result::CellAccess>(&access);
        if (access_cell == nullptr || !*access_cell) {
            return nullptr;
        }
        result->SetCellAccess(std::move(*access_cell));
        if constexpr (PinPolicy == TakePinPolicy::CurrentCell) {
            if (options.prefetch_group && options.offsets.size > 1) {
                result->EnablePrefetch(*this, op_ctx, *options.prefetch_group);
            }
        }
        return result;
    };
    const auto with_policy = [&]<TakePinPolicy PinPolicy>() {
        return options.candidate_mask == nullptr
                   ? make_result.template operator()<false, PinPolicy>()
                   : make_result.template operator()<true, PinPolicy>();
    };
    return options.pin_policy == TakePinPolicy::Batch
               ? with_policy.template operator()<TakePinPolicy::Batch>()
               : with_policy.template operator()<TakePinPolicy::CurrentCell>();
}

}  // namespace milvus
