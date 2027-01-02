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

#include "segcore/storagev2translator/SystemIndexTranslator.h"

#include <algorithm>
#include <fmt/core.h>
#include <limits>
#include <string_view>
#include <utility>

#include "common/Chunk.h"
#include "common/EasyAssert.h"
#include "common/FastMem.h"
#include "segcore/Utils.h"

namespace milvus::segcore::storagev2translator {

namespace {

int64_t
estimate_timestamp_index_bytes(int64_t num_rows, int64_t num_chunks) {
    auto num_slices = std::max<int64_t>(
        1,
        (num_rows + (kTimestampIndexSliceRows - 1)) / kTimestampIndexSliceRows);
    return sizeof(TimestampIndex) +
           num_slices *
               static_cast<int64_t>(sizeof(int64_t) * 2 + sizeof(Timestamp)) +
           num_chunks *
               static_cast<int64_t>(sizeof(const Timestamp*) + sizeof(int64_t));
}

std::unique_ptr<OffsetMap>
create_offset_map(DataType data_type) {
    switch (data_type) {
        case DataType::INT64:
            return std::make_unique<OffsetOrderedArray<int64_t>>();
        case DataType::VARCHAR:
            return std::make_unique<OffsetOrderedArray<std::string>>();
        default:
            ThrowInfo(DataTypeInvalid,
                      "unsupported primary key data type {}",
                      data_type);
    }
    return nullptr;
}

}  // namespace

int64_t
PkIndexTranslator::EstimateBytes(DataType data_type,
                                 int64_t num_rows,
                                 bool is_sorted_by_pk) {
    int64_t width = 0;
    switch (data_type) {
        case DataType::INT64:
            // Sorted keys only need compressed offset->pk.
            width = is_sorted_by_pk ? sizeof(int64_t) : 2 * sizeof(int64_t);
            break;
        case DataType::VARCHAR:
            width = is_sorted_by_pk ? 0 : sizeof(std::string) + 16;
            break;
        default:
            ThrowInfo(DataTypeInvalid,
                      "unsupported primary key data type {}",
                      data_type);
    }
    if (width && num_rows > std::numeric_limits<int64_t>::max() / width) {
        return std::numeric_limits<int64_t>::max();
    }
    return std::max<int64_t>(std::max<int64_t>(num_rows, 0) * width, 1024);
}

TimestampIndexCell::TimestampIndexCell(TimestampIndex timestamp_index,
                                       int64_t num_rows)
    : timestamp_index_(std::move(timestamp_index)),
      byte_size_{estimate_timestamp_index_bytes(num_rows, 1), 0} {
}

PkIndexCell::PkIndexCell(std::unique_ptr<OffsetMap> pk2offset,
                         std::unique_ptr<CompressedInt64PkArray> offset2pk,
                         bool is_int64_pk)
    : pk2offset_(std::move(pk2offset)),
      offset2pk_(std::move(offset2pk)),
      is_int64_pk_(is_int64_pk),
      byte_size_{
          static_cast<int64_t>((pk2offset_ ? pk2offset_->memory_size() : 0) +
                               (offset2pk_ ? offset2pk_->memory_size() : 0)),
          0} {
}

void
PkIndexCell::bulk_get_int64_pks_by_offsets(const int64_t* offsets,
                                           int64_t count,
                                           int64_t* output) const {
    AssertInfo(has_int64_pk_index(),
               "bulk_get_int64_pks_by_offsets requires int64 PK index");
    offset2pk_->bulk_at(offsets, count, output);
}

TimestampIndexTranslator::TimestampIndexTranslator(
    int64_t segment_id,
    std::shared_ptr<ChunkStorage> column,
    int64_t num_rows,
    const std::string& warmup_policy)
    : segment_id_(segment_id),
      column_(std::move(column)),
      num_rows_(num_rows),
      key_(fmt::format("seg_{}_ts_index", segment_id)),
      meta_(
          milvus::cachinglayer::StorageType::MEMORY,
          milvus::cachinglayer::CellIdMappingMode::ALWAYS_ZERO,
          milvus::cachinglayer::CellDataType::SCALAR_INDEX,
          milvus::segcore::getCacheWarmupPolicy(warmup_policy,
                                                /* is_vector */ false,
                                                /* is_index */ false),
          // TODO: Support configuring eviction for internal timestamp indexes.
          /* support_eviction */ true) {
}

size_t
TimestampIndexTranslator::num_cells() const {
    return 1;
}

milvus::cachinglayer::cid_t
TimestampIndexTranslator::cell_id_of(milvus::cachinglayer::uid_t) const {
    return 0;
}

milvus::cachinglayer::LoadingResourceUsage
TimestampIndexTranslator::estimated_loading_usage(
    const std::vector<milvus::cachinglayer::cid_t>& cids) const {
    if (cids.empty()) {
        return {};
    }
    return {
        {estimate_timestamp_index_bytes(num_rows_, column_->num_chunks()), 0},
        {0, 0}};
}

const std::string&
TimestampIndexTranslator::key() const {
    return key_;
}

std::vector<
    std::pair<milvus::cachinglayer::cid_t, std::unique_ptr<TimestampIndexCell>>>
TimestampIndexTranslator::get_cells(
    milvus::OpContext* ctx, const std::vector<milvus::cachinglayer::cid_t>&) {
    CheckCancellation(
        ctx, segment_id_, "TimestampIndexTranslator::get_cells()");

    // Pin column chunks temporarily to build the TimestampIndex, then release.
    // TimestampIndexCell intentionally does NOT hold raw timestamp data or
    // pins to GroupChunk cells — callers read raw timestamps by pinning the
    // timestamp column directly. This avoids a DList deadlock where evicting
    // this cell would unpin GroupChunk cells under the same list_mtx_.
    // TODO(local-format): Keep this system column Raw and preserve GetAllChunks
    // until the full-column pointer consumer accepts a cursor and can honor its
    // borrowed-data lifetime, with equivalent pin/loading behavior.
    auto all_chunks = column_->GetAllChunks(ctx);
    TimestampIndex index;
    if (all_chunks.size() == 1) {
        auto* fixed_chunk = static_cast<FixedWidthChunk*>(all_chunks[0].get());
        auto span = fixed_chunk->Span();
        auto* ts_ptr = static_cast<const Timestamp*>(span.data());
        if (!(static_cast<int64_t>(span.row_count()) == num_rows_)) {
            ThrowInfo(ErrorCode::DataFormatBroken,
                      "timestamp chunk row count {} != expected {}",
                      span.row_count(),
                      num_rows_);
        }
        index = BuildTimestampIndex(ts_ptr, num_rows_);
    } else {
        std::vector<Timestamp> temp(num_rows_);
        size_t offset = 0;
        for (auto& pin : all_chunks) {
            auto* fixed_chunk = static_cast<FixedWidthChunk*>(pin.get());
            auto span = fixed_chunk->Span();
            milvus::fastmem::FastMemcpy(
                temp.data() + offset,
                static_cast<const Timestamp*>(span.data()),
                span.row_count() * sizeof(*temp.data()));
            offset += span.row_count();
        }
        if (!(static_cast<int64_t>(offset) == num_rows_)) {
            ThrowInfo(ErrorCode::DataFormatBroken,
                      "timestamp total row count {} != expected {}",
                      offset,
                      num_rows_);
        }
        index = BuildTimestampIndex(temp.data(), num_rows_);
    }

    std::vector<std::pair<milvus::cachinglayer::cid_t,
                          std::unique_ptr<TimestampIndexCell>>>
        result;
    result.emplace_back(
        0, std::make_unique<TimestampIndexCell>(std::move(index), num_rows_));
    return result;
}

Meta*
TimestampIndexTranslator::meta() {
    return &meta_;
}

PkIndexTranslator::PkIndexTranslator(int64_t segment_id,
                                     std::shared_ptr<ColumnInterface> column,
                                     DataType data_type,
                                     bool is_sorted_by_pk,
                                     const std::string& warmup_policy)
    : segment_id_(segment_id),
      column_(std::move(column)),
      data_type_(data_type),
      is_sorted_by_pk_(is_sorted_by_pk),
      key_(fmt::format("seg_{}_pk_index", segment_id)),
      meta_(milvus::cachinglayer::StorageType::MEMORY,
            milvus::cachinglayer::CellIdMappingMode::ALWAYS_ZERO,
            milvus::cachinglayer::CellDataType::OTHER,
            milvus::segcore::getCacheWarmupPolicy(warmup_policy,
                                                  /* is_vector */ false,
                                                  /* is_index */ true),
            /* support_eviction */ true) {
}

size_t
PkIndexTranslator::num_cells() const {
    return 1;
}

milvus::cachinglayer::cid_t
PkIndexTranslator::cell_id_of(milvus::cachinglayer::uid_t) const {
    return 0;
}

milvus::cachinglayer::LoadingResourceUsage
PkIndexTranslator::estimated_loading_usage(
    const std::vector<milvus::cachinglayer::cid_t>& cids) const {
    if (cids.empty()) {
        return {};
    }
    return {
        {EstimateBytes(data_type_, column_->NumRows(), is_sorted_by_pk_), 0},
        {0, 0}};
}

const std::string&
PkIndexTranslator::key() const {
    return key_;
}

std::vector<
    std::pair<milvus::cachinglayer::cid_t, std::unique_ptr<PkIndexCell>>>
PkIndexTranslator::get_cells(milvus::OpContext* ctx,
                             const std::vector<milvus::cachinglayer::cid_t>&) {
    CheckCancellation(ctx, segment_id_, "PkIndexTranslator::get_cells()");

    std::unique_ptr<OffsetMap> pk2offset;
    std::unique_ptr<CompressedInt64PkArray> offset2pk;

    if (!IsPrimaryKeyDataType(data_type_)) {
        ThrowInfo(DataTypeInvalid,
                  "unsupported primary key data type {}",
                  data_type_);
    }
    const bool is_int64 = data_type_ == DataType::INT64;
    if (!is_sorted_by_pk_) {
        pk2offset = create_offset_map(data_type_);
    }

    if (is_int64) {
        // Keep the INT64 index even when a zero-cell Raw column cannot be scanned.
        offset2pk = std::make_unique<CompressedInt64PkArray>();
    }

    const auto rows = static_cast<int64_t>(column_->NumRows());
    if (rows > 0 && !is_int64 && !pk2offset) {
        // Sorted VARCHAR only needs the warmup performed when opening the cursor.
        auto options = ScanOptions::ForData(0, TargetType::None);
        options.prefetch = true;
        column_->Scan(ctx, options);
    } else if (rows > 0) {
        auto all_pks = is_int64
                           ? std::make_unique_for_overwrite<int64_t[]>(rows)
                           : nullptr;
        auto cursor = column_->Scan(
            ctx,
            ScanOptions::ForData(
                0,
                is_int64 ? TargetType::Int64 : TargetType::StringView,
                ScanPinPolicy::CursorOwned,
                /*prefetch=*/true));
        if (!cursor) {
            ThrowInfo(ErrorCode::Unsupported,
                      "primary key column in segment {} does not support Scan",
                      segment_id_);
        }
        int64_t offset = 0;
        while (offset < rows) {
            ScanBatch batch;
            CheckCancellation(
                ctx, segment_id_, "PkIndexTranslator::get_cells()");
            const bool has_batch = cursor->Next(
                rows - offset, ScanReadMode::DataAndValidity, &batch);
            AssertInfo(has_batch && batch.row_id_start == offset &&
                           batch.size > 0 && batch.size <= rows - offset &&
                           !batch.data_skipped,
                       "invalid primary key scan at row {} of {}",
                       offset,
                       rows);
            if (batch.validity) {
                for (int64_t i = 0; i < batch.size; ++i) {
                    AssertInfo(batch.validity[i],
                               "null primary key at row {}",
                               offset + i);
                }
            }
            // Consume borrowed values before the cursor advances. The INT64
            // buffer also supplies aligned input for the compressed index.
            if (is_int64) {
                milvus::fastmem::FastMemcpy(all_pks.get() + offset,
                                            batch.values.data_as<int64_t>(),
                                            batch.size * sizeof(int64_t));
                if (pk2offset) {
                    for (int64_t i = offset; i < offset + batch.size; ++i) {
                        pk2offset->insert(all_pks[i], i);
                    }
                }
            } else {
                const auto* keys = batch.values.data_as<std::string_view>();
                for (int64_t i = 0; i < batch.size; ++i) {
                    pk2offset->insert(std::string(keys[i]), offset + i);
                }
            }
            offset += batch.size;
        }
        if (is_int64) {
            // Release the last source pin before compressing the owned keys.
            cursor.reset();
            offset2pk->build(all_pks.get(), rows);
        }
    }

    if (pk2offset) {
        pk2offset->seal();
    }

    std::vector<
        std::pair<milvus::cachinglayer::cid_t, std::unique_ptr<PkIndexCell>>>
        result;
    result.emplace_back(
        0,
        std::make_unique<PkIndexCell>(
            std::move(pk2offset), std::move(offset2pk), is_int64));
    return result;
}

Meta*
PkIndexTranslator::meta() {
    return &meta_;
}

}  // namespace milvus::segcore::storagev2translator
