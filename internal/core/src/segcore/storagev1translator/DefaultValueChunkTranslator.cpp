// Copyright (C) 2019-2025 Zilliz. All rights reserved.
//
// Licensed under the Apache License, Version 2.0 (the "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software distributed under the License
// is distributed on an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express
// or implied. See the License for the specific language governing permissions and limitations under the License

#include "segcore/storagev1translator/DefaultValueChunkTranslator.h"
#include "storage/LocalFileIOPool.h"

#include <assert.h>
#include <algorithm>
#include <bit>
#include <string_view>
#include <cstdint>
#include <filesystem>

#include "arrow/api.h"
#include "arrow/array/builder_base.h"
#include "arrow/array/builder_binary.h"
#include "arrow/array/builder_nested.h"
#include "common/Array.h"
#include "common/Chunk.h"
#include "common/ChunkWriter.h"
#include "common/ColumnarArrayChunk.h"
#include "common/Consts.h"
#include "common/EasyAssert.h"
#include "common/Schema.h"
#include "common/Utils.h"
#include "common/Json.h"
#include "common/Types.h"
#include "common/protobuf_utils.h"
#include "fmt/core.h"
#include "folly/coro/BlockingWait.h"
#include "mmap/Types.h"
#include "pb/schema.pb.h"
#include "segcore/Utils.h"
#include "segcore/load_resource/LoadResourceFormulas.h"
#include "storage/Util.h"
#include "storage/StatusToErrorCode.h"

namespace milvus::segcore::storagev1translator {

namespace {

// Each default string element is null. ColumnarArrayChunk stores parent and
// string offsets plus aligned validity bitmaps, with one sentinel per cell.
DefaultLoadEstimate
StructTextDefaultBuffers(const FieldMeta& field,
                         uint64_t rows,
                         uint64_t elements) {
    constexpr auto per_cell =
        DefaultValueChunkTranslator::kTargetCellBytes / sizeof(Array);
    const auto cells = rows / per_cell + (rows % per_cell != 0);
    const auto buffers =
        [&](uint64_t parents, uint64_t strings, uint64_t count) {
            const auto offsets = SaturatingAdd(
                SaturatingMultiply(parents + count, sizeof(ArrayOffset)),
                SaturatingMultiply(strings + count, sizeof(uint32_t)));
            const auto validity = [&](uint64_t n) {
                // Rounding each bitmap separately can cost another word per cell.
                return SaturatingMultiply(n / 64 + count, sizeof(uint64_t));
            };
            const auto bits = SaturatingAdd(
                field.is_nullable() ? validity(parents) : 0, validity(strings));
            return SaturatingAdd(SaturatingAdd(offsets, bits),
                                 SaturatingMultiply(count, MMAP_ARRAY_PADDING));
        };
    const auto cell_rows = std::min<uint64_t>(rows, per_cell);
    const auto cell_elements = std::min<uint64_t>(
        elements, load_resource::TextDocumentCount(field, cell_rows, elements));
    // The Arrow list and its encoded representation coexist during conversion.
    return {SaturatingMultiply(buffers(cell_rows, cell_elements, 1), 2u),
            buffers(rows, elements, cells)};
}

}  // namespace

DefaultLoadEstimate
DefaultValueChunkTranslator::EstimateLoadCost(
    const FieldMeta& field,
    uint64_t rows,
    std::optional<uint64_t> struct_text_elements) {
    uint64_t metadata_bytes = 0;
    // Sparse defaults are empty; include a descriptor per row.
    const auto width = IsSparseFloatVectorDataType(field.get_data_type())
                           ? sizeof(std::string_view)
                           : field.get_sizeof();
    auto bytes = SaturatingMultiply(rows, width);
    const bool struct_child =
        field.is_element_nullable() && GetStructNameForArrayField(field);
    if (field.get_data_type() == DataType::VECTOR_ARRAY &&
        field.is_nullable() && !field.has_default_value() && !struct_child) {
        // Null arrays use one cell with row offsets/lengths and no vectors.
        // Match VectorArrayChunkWriter, including its terminal offset.
        const uint64_t words_per_row = field.is_element_nullable() ? 3 : 2;
        bytes = SaturatingAdd(
            SaturatingMultiply(
                SaturatingAdd(SaturatingMultiply(rows, words_per_row), 1u),
                sizeof(uint32_t)),
            SaturatingAdd((rows + 7) / 8, MMAP_ARRAY_PADDING));
    }
    constexpr uint64_t cell_target = kTargetCellBytes;
    // Vector defaults use a single cell. Scalar cells target 64 KiB.
    uint64_t cell_bytes = IsVectorDataType(field.get_data_type())
                              ? bytes
                              : std::min(bytes, cell_target);
    // The translator reuses its primary buffer across cells. Only a
    // different-sized tail with its own layout needs another buffer.
    uint64_t retained = cell_bytes;
    const bool geometry = field.get_data_type() == DataType::GEOMETRY;
    if (IsOrdinaryVectorDataType(field.get_data_type()) &&
        !IsSparseFloatVectorDataType(field.get_data_type()) &&
        field.is_nullable() && !field.has_default_value()) {
        // NullableVectorChunkWriter keeps only valid payloads. Arrow's
        // temporary BinaryArray still needs offsets and a validity bitmap.
        retained = (rows + 7) / 8;
        cell_bytes = SaturatingAdd(
            retained, SaturatingMultiply(rows + 1, sizeof(int32_t)));
    } else if (field.is_string() || geometry) {
        uint64_t value_bytes = 0;
        if (field.has_default_value()) {
            const auto& value = *field.default_value();
            value_bytes = geometry ? value.bytes_data().size()
                                   : value.string_data().size();
        }
        const auto padding =
            geometry ? MMAP_GEOMETRY_PADDING : MMAP_STRING_PADDING;
        const auto rows_per_cell =
            std::max<uint64_t>(1, cell_target / SaturatingAdd(value_bytes, 1u));
        const auto buffer_bytes = [&](uint64_t n) -> uint64_t {
            if (!n) {
                return 0;
            }
            return SaturatingAdd(SaturatingMultiply(n, value_bytes),
                                 (n + 1) * sizeof(uint32_t) + padding +
                                     (field.is_nullable() ? (n + 7) / 8 : 0));
        };
        const auto full_cells = rows / rows_per_cell;
        const auto tail = buffer_bytes(rows % rows_per_cell);
        const auto primary = full_cells ? buffer_bytes(rows_per_cell) : 0;
        // Long defaults can create one cell per row. The translator keeps
        // row boundaries and a virtual-to-physical map even with mmap.
        if (rows > rows_per_cell) {
            const auto cells = full_cells + (tail != 0);
            const auto virtual_rows = std::bit_floor(rows / cells);
            const auto virtual_cells = 1 + (rows - 1) / virtual_rows;
            metadata_bytes = SaturatingMultiply(
                SaturatingAdd(full_cells + 2, virtual_cells), sizeof(int64_t));
        }
        retained = SaturatingAdd(primary, tail);
        cell_bytes = std::max(primary, tail);
    } else if (struct_child) {
        // Only a local text build scans the deferred child during load.
        if (struct_text_elements) {
            return StructTextDefaultBuffers(field, rows, *struct_text_elements);
        }
        return {};
    } else if (!IsVectorDataType(field.get_data_type())) {
        if (IsVariableDataType(field.get_data_type())) {
            // shortcut: bound variable primary and tail until their exact
            // encoded layouts are available during preparation.
            retained = std::min(bytes, 2 * cell_target);
        } else if (field.is_nullable() && width > 0) {
            const auto per_cell = std::max<uint64_t>(1, cell_target / width);
            const auto primary_rows = std::min(rows, per_cell);
            const auto tail_rows = rows > per_cell ? rows % per_cell : 0;
            cell_bytes = primary_rows * width + (primary_rows + 7) / 8;
            retained = cell_bytes + tail_rows * width + (tail_rows + 7) / 8;
        }
    }
    return {cell_bytes, retained, metadata_bytes};
}

DefaultValueChunkTranslator::DefaultValueChunkTranslator(
    int64_t segment_id,
    FieldMeta field_meta,
    FieldDataInfo field_data_info,
    bool use_mmap,
    bool mmap_populate,
    const std::string& warmup_policy,
    MmapChunkWritebackMode writeback_mode,
    std::shared_ptr<const IStructElementOffsets> struct_offsets)
    : total_rows_(field_data_info.row_count),
      segment_id_(segment_id),
      key_(
          fmt::format("seg_{}_f_{}_def", segment_id, field_data_info.field_id)),
      use_mmap_(use_mmap),
      mmap_populate_(mmap_populate),
      writeback_mode_(writeback_mode),
      mmap_dir_path_(field_data_info.mmap_dir_path),
      field_meta_(field_meta),
      struct_offsets_(std::move(struct_offsets)),
      meta_(use_mmap ? milvus::cachinglayer::StorageType::DISK
                     : milvus::cachinglayer::StorageType::MEMORY,
            // For default-value fields, one logical chunk per caching cell.
            // Cell IDs are identical to chunk IDs.
            milvus::cachinglayer::CellIdMappingMode::IDENTICAL,
            milvus::segcore::getCellDataType(
                IsVectorDataType(field_meta.get_data_type()),
                /* is_index */ false),
            milvus::segcore::getCacheWarmupPolicy(
                warmup_policy,
                IsVectorDataType(field_meta.get_data_type()),
                /* is_index */ false,
                /* in_load_list, set to false to reduce memory usage */ false),
            /* support_eviction */ false,
            field_data_info.shard) {
    // Split rows into ~64KB cells according to value_size().
    // Fallback to single-cell if value_size() is not well-defined.
    auto vsize = this->value_size();
    int64_t rows_per_cell = total_rows_;
    if (vsize > 0) {
        rows_per_cell = std::max<int64_t>(
            1, kTargetCellBytes / static_cast<int64_t>(vsize));
    }
    // primary_cell_rows_ is the standard cell row count, but should not exceed
    // total_rows_.
    primary_cell_rows_ = std::min(rows_per_cell, total_rows_);

    meta_.num_rows_until_chunk_.clear();
    meta_.num_rows_until_chunk_.reserve(
        static_cast<size_t>(total_rows_ / rows_per_cell) + 2);
    meta_.num_rows_until_chunk_.push_back(0);
    while (meta_.num_rows_until_chunk_.back() < total_rows_) {
        auto prev = meta_.num_rows_until_chunk_.back();
        auto remain = total_rows_ - prev;
        auto this_rows = std::min(remain, rows_per_cell);
        meta_.num_rows_until_chunk_.push_back(prev + this_rows);
    }

    auto nr_chunks =
        static_cast<int64_t>(meta_.num_rows_until_chunk_.size() - 1);
    virtual_chunk_config(total_rows_,
                         nr_chunks,
                         meta_.num_rows_until_chunk_,
                         meta_.virt_chunk_order_,
                         meta_.vcid_to_cid_arr_);

    field_id_ = field_data_info.field_id;
    // Buffer sharing is only safe for non-nullable fixed-width types, where
    // there is no null bitmap and data_start_ == data_ regardless of row count.
    // For nullable types, the null bitmap size (ceil(row_nums/8)) affects
    // data_start_ offset in FixedWidthChunk, so sharing a buffer built for N
    // rows with a chunk claiming M rows would cause data_start_ to be wrong.
    // For variable-length types, buffer layout (offsets position) also depends
    // on exact row count.
    can_share_buffer_ = !IsVariableDataType(field_meta_.get_data_type()) &&
                        !field_meta_.is_nullable() && !struct_offsets_;

    // Pre-build primary buffer for all primary cells
    if (primary_cell_rows_ > 0 && !struct_offsets_) {
        primary_buffer_ = build_buffer_for_rows(0, primary_cell_rows_, "");
    }

    // For variable-length types, check if tail cell has different row count
    if (!struct_offsets_ && !can_share_buffer_ && num_cells() > 1) {
        auto last_cid = num_cells() - 1;
        auto tail_rows = meta_.num_rows_until_chunk_[last_cid + 1] -
                         meta_.num_rows_until_chunk_[last_cid];
        if (tail_rows != primary_cell_rows_) {
            tail_buffer_ = build_buffer_for_rows(
                meta_.num_rows_until_chunk_[last_cid], tail_rows, "_tail");
            tail_cell_rows_ = tail_rows;
        }
    }
}

DefaultValueChunkTranslator::~DefaultValueChunkTranslator() {
}

size_t
DefaultValueChunkTranslator::num_cells() const {
    return meta_.num_rows_until_chunk_.size() > 0
               ? meta_.num_rows_until_chunk_.size() - 1
               : 0;
}

milvus::cachinglayer::cid_t
DefaultValueChunkTranslator::cell_id_of(milvus::cachinglayer::uid_t uid) const {
    return uid;
}

int64_t
DefaultValueChunkTranslator::value_size() const {
    int64_t value_size = 0;
    switch (field_meta_.get_data_type()) {
        case milvus::DataType::BOOL:
            value_size = sizeof(bool);
            break;
        case milvus::DataType::INT8:
            value_size = sizeof(int8_t);
            break;
        case milvus::DataType::INT16:
            value_size = sizeof(int16_t);
            break;
        case milvus::DataType::INT32:
            value_size = sizeof(int32_t);
            break;
        case milvus::DataType::INT64:
            value_size = sizeof(int64_t);
            break;
        case milvus::DataType::TIMESTAMPTZ:
            value_size = sizeof(int64_t);
            break;
        case milvus::DataType::FLOAT:
            value_size = sizeof(float);
            break;
        case milvus::DataType::DOUBLE:
            value_size = sizeof(double);
            break;
        case milvus::DataType::VARCHAR:
        case milvus::DataType::STRING:
        case milvus::DataType::TEXT:
            if (field_meta_.default_value().has_value()) {
                const auto& default_value = field_meta_.default_value().value();
                value_size = default_value.string_data().size() +
                             1;  // +1 for null terminator
            } else {
                value_size = 1;  // 1 for null
            }
            break;
        case milvus::DataType::GEOMETRY:
            value_size =
                field_meta_.default_value().has_value()
                    ? field_meta_.default_value()->bytes_data().size() + 1
                    : 1;
            break;
        case milvus::DataType::JSON:
            value_size = sizeof(Json);
            break;
        case milvus::DataType::ARRAY:
            value_size = sizeof(Array);
            break;
        case milvus::DataType::VECTOR_ARRAY:
            AssertInfo(field_meta_.is_nullable() || struct_offsets_,
                       "only nullable vector array fields can be "
                       "dynamically added");
            value_size = 0;
            break;
        case milvus::DataType::VECTOR_FLOAT:
        case milvus::DataType::VECTOR_BINARY:
        case milvus::DataType::VECTOR_FLOAT16:
        case milvus::DataType::VECTOR_BFLOAT16:
        case milvus::DataType::VECTOR_INT8:
        case milvus::DataType::VECTOR_SPARSE_U32_F32:
            AssertInfo(field_meta_.is_nullable(),
                       "only nullable vector fields can be dynamically added");
            value_size = 0;
            break;
        default:
            ThrowInfo(DataTypeInvalid,
                      "unsupported default value data type {}",
                      field_meta_.get_data_type());
    }
    return value_size;
}

milvus::cachinglayer::LoadingResourceUsage
DefaultValueChunkTranslator::estimated_loading_usage(
    const std::vector<milvus::cachinglayer::cid_t>& cids) const {
    // TODO: cells share a buffer, but retain the per-cell resident allowance.
    const auto value_size = this->value_size();
    int64_t cell_bytes = 0;
    for (const auto cid : cids) {
        const auto rows_begin = meta_.num_rows_until_chunk_[cid];
        const auto rows = meta_.num_rows_until_chunk_[cid + 1] - rows_begin;
        if (struct_offsets_) {
            std::vector<int32_t> starts(rows + 1);
            struct_offsets_->CopyRowElementStarts(
                rows_begin, rows, starts.data());
            const auto elements = starts.back() - starts.front();
            cell_bytes += (rows + elements + 1) * sizeof(int64_t) +
                          (rows + elements + 7) / 8 +
                          elements * std::max<int64_t>(1, value_size);
        } else {
            cell_bytes += value_size * rows;
        }
    }
    return {use_mmap_ ? cachinglayer::ResourceUsage{0, cell_bytes}
                      : cachinglayer::ResourceUsage{cell_bytes, 0},
            {},
            {}};
}

const std::string&
DefaultValueChunkTranslator::key() const {
    return key_;
}

bool
DefaultValueChunkTranslator::struct_row_is_valid(int64_t row) const {
    // Sealed struct offsets are built from the struct's offsets provider
    // (BuildFromColumn) or as all-zero offsets for a struct the segment
    // predates (BuildAllZeros); both record the parent row validity, so the
    // backfill takes it from the offsets and never reads a sibling column
    // again. Offsets without row validity (growing offsets, used by tests)
    // keep the previous rule: rows of a nullable struct are null.
    if (struct_offsets_->HasRowValidity()) {
        return struct_offsets_->IsRowValid(row);
    }
    return !field_meta_.is_nullable();
}

milvus::ChunkBuffer
DefaultValueChunkTranslator::build_buffer_for_rows(
    int64_t row_begin, int64_t num_rows, const std::string& suffix) const {
    auto data_type = field_meta_.get_data_type();
    arrow::ArrayVector array_vec;
    if (struct_offsets_) {
        auto builder = milvus::storage::CreateArrowBuilder(field_meta_);
        auto* lists = dynamic_cast<arrow::ListBuilder*>(builder.get());
        AssertInfo(lists != nullptr,
                   "struct sub-field {} requires Arrow list builder",
                   field_id_);
        std::vector<int32_t> starts(num_rows + 1);
        struct_offsets_->CopyRowElementStarts(
            row_begin, num_rows, starts.data());
        for (int64_t i = 0; i < num_rows; ++i) {
            const bool valid = struct_row_is_valid(row_begin + i);
            auto elements = starts[i + 1] - starts[i];
            AssertInfo(valid || elements == 0,
                       "null struct row {} has {} elements",
                       row_begin + i,
                       elements);
            auto status = valid ? lists->Append() : lists->AppendNull();
            if (status.ok() && valid) {
                status = lists->value_builder()->AppendNulls(elements);
            }
            if (!status.ok()) {
                ThrowInfo(storage::ArrowStatusToErrorCode(status),
                          "failed to build struct default row {}: {}",
                          row_begin + i,
                          status.ToString());
            }
        }
        auto result = builder->Finish();
        if (!result.ok()) {
            ThrowInfo(storage::ArrowStatusToErrorCode(result.status()),
                      "failed to finish struct default cell: {}",
                      result.status().ToString());
        }
        array_vec.emplace_back(result.ValueUnsafe());
    } else if (field_meta_.is_native_list_array()) {
        AssertInfo(field_meta_.is_nullable(),
                   "only nullable native-list array fields can be "
                   "dynamically added");
        AssertInfo(!field_meta_.has_default_value(),
                   "native-list array default values are not supported");
        auto result =
            arrow::MakeArrayOfNull(GetArrowDataType(field_meta_), num_rows);
        if (!result.ok()) {
            ThrowInfo(storage::ArrowStatusToErrorCode(result),
                      "failed to build null array rows: {}",
                      result.status().ToString());
        }
        array_vec.emplace_back(*result);
    } else {
        std::shared_ptr<arrow::ArrayBuilder> builder;

        if (data_type == milvus::DataType::VECTOR_ARRAY) {
            AssertInfo(field_meta_.is_nullable(),
                       "only nullable vector array fields can be "
                       "dynamically added");
            builder = milvus::storage::CreateArrowBuilder(
                data_type,
                field_meta_.get_element_type(),
                field_meta_.get_dim(),
                true);
        } else if (IsVectorDataType(data_type)) {
            AssertInfo(field_meta_.is_nullable(),
                       "only nullable vector fields can be dynamically added");
            builder = std::make_shared<arrow::BinaryBuilder>();
        } else {
            builder = milvus::storage::CreateArrowBuilder(data_type);
        }

        arrow::Status ast;
        if (field_meta_.default_value().has_value()) {
            ast = builder->Reserve(num_rows);
            if (!ast.ok()) {
                ThrowInfo(milvus::storage::ArrowStatusToErrorCode(ast),
                          "reserve arrow builder failed: {}",
                          ast.ToString());
            }
            auto default_scalar =
                storage::CreateArrowScalarFromDefaultValue(field_meta_);
            ast = builder->AppendScalar(*default_scalar, num_rows);
        } else {
            ast = builder->AppendNulls(num_rows);
        }
        if (!ast.ok()) {
            ThrowInfo(milvus::storage::ArrowStatusToErrorCode(ast),
                      "append null/default values to arrow builder failed: {}",
                      ast.ToString());
        }

        auto finish_result = builder->Finish();
        if (!finish_result.ok()) {
            // ValueOrDie would abort the process; a Finish failure (allocation)
            // must surface as a classified, retriable error instead.
            ThrowInfo(
                milvus::storage::ArrowStatusToErrorCode(finish_result.status()),
                "finish arrow builder for default values failed: {}",
                finish_result.status().ToString());
        }
        array_vec.emplace_back(finish_result.ValueUnsafe());
    }

    if (!use_mmap_ || mmap_dir_path_.empty()) {
        return milvus::create_chunk_buffer(
            field_meta_, array_vec, mmap_populate_);
    } else {
        auto filepath =
            std::filesystem::path(mmap_dir_path_) /
            fmt::format("seg_{}_f_{}_def{}", segment_id_, field_id_, suffix);
        std::filesystem::create_directories(filepath.parent_path());
        return milvus::create_chunk_buffer(field_meta_,
                                           array_vec,
                                           mmap_populate_,
                                           filepath.string(),
                                           proto::common::LoadPriority::HIGH,
                                           writeback_mode_);
    }
}

std::vector<
    std::pair<milvus::cachinglayer::cid_t, std::unique_ptr<milvus::Chunk>>>
DefaultValueChunkTranslator::get_cells(
    milvus::OpContext* ctx,
    const std::vector<milvus::cachinglayer::cid_t>& cids) {
    return folly::coro::blockingWait(get_cells_async(ctx, cids));
}

folly::coro::Task<DefaultValueChunkTranslator::CellResults>
DefaultValueChunkTranslator::get_cells_async(
    milvus::OpContext* ctx, const std::vector<cachinglayer::cid_t>& cids) {
    auto load = [&]() -> CellResults {
        std::vector<std::pair<milvus::cachinglayer::cid_t,
                              std::unique_ptr<milvus::Chunk>>>
            res;
        res.reserve(cids.size());

        for (auto cid : cids) {
            assert(cid + 1 < meta_.num_rows_until_chunk_.size());

            auto rows_begin = meta_.num_rows_until_chunk_[cid];
            auto rows_end = meta_.num_rows_until_chunk_[cid + 1];
            auto num_rows = rows_end - rows_begin;

            std::unique_ptr<milvus::Chunk> chunk;
            if (struct_offsets_) {
                auto buffer = build_buffer_for_rows(
                    rows_begin, num_rows, fmt::format("_cell_{}", cid));
                chunk = milvus::make_chunk_from_buffer(field_meta_, buffer, 0);
            } else if (can_share_buffer_) {
                // Fixed-width types: share the pre-built buffer, override row count
                AssertInfo(primary_buffer_.has_value(),
                           "primary buffer is not initialized");
                chunk = milvus::make_chunk_from_buffer(
                    field_meta_, primary_buffer_.value(), num_rows);
            } else {
                // Variable-length types: use matching buffer (primary or tail)
                // because buffer layout (null bitmap, offsets) must match row count.
                // row_nums_override=0: use the buffer's own row_nums.
                if (tail_buffer_.has_value() && num_rows == tail_cell_rows_) {
                    chunk = milvus::make_chunk_from_buffer(
                        field_meta_, tail_buffer_.value(), 0);
                } else {
                    AssertInfo(primary_buffer_.has_value(),
                               "primary buffer is not initialized");
                    chunk = milvus::make_chunk_from_buffer(
                        field_meta_, primary_buffer_.value(), 0);
                }
            }
            res.emplace_back(cid, std::move(chunk));
        }

        return res;
    };
    if (struct_offsets_ && use_mmap_ && !mmap_dir_path_.empty()) {
        CellResults result;
        co_await storage::RunLocalFileIOAsync(
            [&] { result = load(); }, proto::common::LoadPriority::HIGH);
        co_return result;
    }
    co_return load();
}

}  // namespace milvus::segcore::storagev1translator
