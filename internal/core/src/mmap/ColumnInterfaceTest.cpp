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

#include <gtest/gtest.h>

#include <arrow/array/builder_binary.h>
#include <arrow/array/builder_nested.h>
#include <arrow/array/builder_primitive.h>
#include <array>
#include <cstring>
#include <condition_variable>
#include <chrono>
#include <future>
#include <mutex>
#include <iterator>
#include <limits>
#include <memory>
#include <numeric>
#include <optional>
#include <set>
#include <string>
#include <tuple>
#include <unordered_map>
#include <utility>
#include <vector>

#include <folly/ScopeGuard.h>

#include "common/Chunk.h"
#include "common/ChunkWriter.h"
#include "common/GroupChunk.h"
#include "fmt/core.h"
#include "mmap/ColumnGetter.h"
#include "mmap/ChunkedColumn.h"
#include "mmap/ChunkedColumnFilter.h"
#include "mmap/ChunkedColumnGroup.h"
#include "storage/PrefetchThreadPool.h"
#include "storage/Util.h"
#include "test_utils/cachinglayer_test_utils.h"
#include "common/TypesPlanPb.h"

namespace milvus {
namespace {

using detail::OffsetLookupOptions;
using detail::OffsetLookupStrategy;
using detail::RawColumnPlanner;

template <typename C>
concept ExposesChunk = requires(const C& c) { c.GetChunk(nullptr, 0); };
static_assert(!ExposesChunk<ColumnInterface>);
static_assert(ExposesChunk<RawColumnBase>);

constexpr int32_t kElementSize = 4;
constexpr int64_t kTestFieldId = 1;
constexpr int64_t kVectorArrayFieldId = 2;
constexpr int64_t kVectorArrayRows = 4;
constexpr int64_t kVectorArrayDim = 2;

// Translators may complete on either the demand thread or a prefetch worker.
class FetchedCells {
 public:
    void
    insert(cachinglayer::cid_t id) {
        std::lock_guard lock(mutex_);
        ids_.insert(id);
        changed_.notify_all();
    }
    auto
    Snapshot() const {
        std::lock_guard lock(mutex_);
        return ids_;
    }
    bool
    WaitFor(std::set<cachinglayer::cid_t> expected) {
        std::unique_lock lock(mutex_);
        return changed_.wait_for(lock, std::chrono::seconds(5), [&] {
            return std::includes(
                ids_.begin(), ids_.end(), expected.begin(), expected.end());
        });
    }

 private:
    mutable std::mutex mutex_;
    std::condition_variable changed_;
    std::set<cachinglayer::cid_t> ids_;
};

struct ColumnFixture {
    std::shared_ptr<ChunkStorage> column;
    std::shared_ptr<FetchedCells> fetched;
    std::shared_ptr<std::vector<std::vector<int64_t>>> pin_requests;
    // Keeps chunk data buffers alive for the column's lifetime.
    std::shared_ptr<void> buffer_holder;
    // Proxy columns delegate cache ownership to their shared group.
    std::shared_ptr<ChunkedColumnGroup> group;
    std::shared_ptr<std::vector<int64_t>> cell_reads;
};

struct ColumnSpec {
    std::vector<int64_t> rows_per_chunk;
    std::vector<std::vector<bool>> valid_patterns;  // empty => all valid
    bool nullable{true};
    DataType data_type{DataType::VECTOR_INT8};
    // Primitive ChunkWriter keeps one payload slot per logical row. Some
    // positional-access tests intentionally exercise the legacy compact
    // fixture, while scan tests use the production dense layout.
    bool dense_nullable_payload{false};
};

FieldMeta
MakeTestFieldMeta(const ColumnSpec& spec) {
    if (IsVectorDataType(spec.data_type)) {
        return FieldMeta(FieldName("t"),
                         FieldId(kTestFieldId),
                         spec.data_type,
                         kElementSize,
                         std::nullopt,
                         spec.nullable,
                         std::nullopt);
    }
    return FieldMeta(FieldName("t"),
                     FieldId(kTestFieldId),
                     spec.data_type,
                     spec.nullable,
                     std::nullopt);
}

struct VectorArrayColumnFixture {
    std::shared_ptr<ChunkStorage> column;
    std::shared_ptr<void> buffer_holder;
};

std::vector<char>
BuildChunkBuffer(int64_t row_num,
                 const std::vector<bool>* pattern,
                 bool nullable,
                 int64_t start_logical_offset,
                 bool dense_nullable_payload = false) {
    const int32_t bitmap_bytes = nullable ? (row_num + 7) / 8 : 0;
    std::vector<char> buf(bitmap_bytes + row_num * kElementSize, 0);
    int64_t physical_offset = 0;
    if (nullable) {
        for (int64_t j = 0; j < row_num; ++j) {
            const bool v = pattern ? (*pattern)[j] : true;
            if (v) {
                buf[j >> 3] |= (1 << (j & 0x07));
            }
            const int32_t value = start_logical_offset + j;
            const auto value_offset =
                dense_nullable_payload ? j : physical_offset;
            if (dense_nullable_payload || v) {
                std::memcpy(
                    buf.data() + bitmap_bytes + value_offset * kElementSize,
                    &value,
                    sizeof(value));
            }
            physical_offset += v ? 1 : 0;
        }
    } else {
        for (int64_t j = 0; j < row_num; ++j) {
            const int32_t value = start_logical_offset + j;
            std::memcpy(buf.data() + bitmap_bytes + j * kElementSize,
                        &value,
                        sizeof(value));
        }
    }
    return buf;
}

std::vector<char>
BuildNullableVectorArrayChunkBuffer() {
    const auto bitmap_bytes = (kVectorArrayRows + 7) / 8;
    const auto header_bytes = sizeof(uint32_t) * (kVectorArrayRows * 2 + 1);
    const std::array<float, 6> payload{1.0F, 2.0F, 3.0F, 4.0F, 5.0F, 6.0F};
    const auto payload_bytes = payload.size() * sizeof(float);

    std::vector<char> buf(
        bitmap_bytes + header_bytes + payload_bytes + MMAP_ARRAY_PADDING, 0);
    buf[0] = 0b00001101;  // rows 0, 2, and 3 are valid; row 1 is null.

    const auto payload_offset =
        static_cast<uint32_t>(bitmap_bytes + header_bytes);
    const auto row0_end =
        payload_offset + static_cast<uint32_t>(kVectorArrayDim * sizeof(float));
    const auto row3_end =
        row0_end + static_cast<uint32_t>(2 * kVectorArrayDim * sizeof(float));
    const std::array<uint32_t, kVectorArrayRows * 2 + 1> header{
        payload_offset,
        1,
        row0_end,
        0,
        row0_end,
        0,
        row0_end,
        2,
        row3_end,
    };
    std::memcpy(buf.data() + bitmap_bytes,
                header.data(),
                header.size() * sizeof(uint32_t));
    std::memcpy(buf.data() + payload_offset, payload.data(), payload_bytes);
    return buf;
}

std::unique_ptr<FixedWidthChunk>
MakeFixedChunk(int64_t row_num, bool nullable, char* data, size_t size) {
    auto guard = std::make_shared<ChunkMmapGuard>(nullptr, 0, "");
    return std::make_unique<FixedWidthChunk>(
        row_num, 1, data, size, kElementSize, nullable, guard);
}

std::unique_ptr<VectorArrayChunk>
MakeVectorArrayChunk(char* data, size_t size) {
    auto guard = std::make_shared<ChunkMmapGuard>(nullptr, 0, "");
    return std::make_unique<VectorArrayChunk>(kVectorArrayDim,
                                              kVectorArrayRows,
                                              data,
                                              size,
                                              DataType::VECTOR_FLOAT,
                                              guard,
                                              /*nullable=*/true);
}

std::vector<char>
BuildStringChunkBuffer(const std::vector<std::string>& values) {
    const auto header_bytes = sizeof(uint32_t) * (values.size() + 1);
    size_t payload_bytes = 0;
    for (const auto& value : values) {
        payload_bytes += value.size();
    }

    std::vector<char> buffer(header_bytes + payload_bytes, 0);
    auto* offsets = reinterpret_cast<uint32_t*>(buffer.data());
    uint32_t next_offset = static_cast<uint32_t>(header_bytes);
    offsets[0] = next_offset;
    for (size_t i = 0; i < values.size(); ++i) {
        std::memcpy(
            buffer.data() + next_offset, values[i].data(), values[i].size());
        next_offset += static_cast<uint32_t>(values[i].size());
        offsets[i + 1] = next_offset;
    }
    return buffer;
}

class CountingChunkTranslator : public TestChunkTranslator {
 public:
    CountingChunkTranslator(std::vector<int64_t> rows,
                            std::string key,
                            std::vector<std::unique_ptr<Chunk>>&& chunks,
                            std::shared_ptr<FetchedCells> fetched)
        : TestChunkTranslator(
              std::move(rows), std::move(key), std::move(chunks)),
          fetched_(std::move(fetched)) {
    }

    std::vector<std::pair<cachinglayer::cid_t, std::unique_ptr<Chunk>>>
    get_cells(milvus::OpContext* ctx,
              const std::vector<cachinglayer::cid_t>& cids) override {
        for (auto c : cids) {
            fetched_->insert(c);
        }
        return TestChunkTranslator::get_cells(ctx, cids);
    }

 private:
    std::shared_ptr<FetchedCells> fetched_;
};

class CountingGroupChunkTranslator : public TestGroupChunkTranslator {
 public:
    CountingGroupChunkTranslator(
        size_t num_fields,
        std::vector<int64_t> rows,
        std::string key,
        std::vector<std::unique_ptr<GroupChunk>>&& chunks,
        std::shared_ptr<FetchedCells> fetched)
        : TestGroupChunkTranslator(
              num_fields, std::move(rows), std::move(key), std::move(chunks)),
          fetched_(std::move(fetched)) {
    }

    std::vector<std::pair<cachinglayer::cid_t, std::unique_ptr<GroupChunk>>>
    get_cells(milvus::OpContext* ctx,
              const std::vector<cachinglayer::cid_t>& cids) override {
        for (auto c : cids) {
            fetched_->insert(c);
        }
        return TestGroupChunkTranslator::get_cells(ctx, cids);
    }

 private:
    std::shared_ptr<FetchedCells> fetched_;
};

class ScanCountingChunkedColumn : public ChunkedColumn {
 public:
    ScanCountingChunkedColumn(
        std::shared_ptr<CacheSlot<Chunk>> slot,
        const FieldMeta& field_meta,
        std::shared_ptr<std::vector<std::vector<int64_t>>> pin_requests,
        std::shared_ptr<std::vector<int64_t>> cell_reads)
        : ChunkedColumn(std::move(slot), field_meta),
          pin_requests_(std::move(pin_requests)),
          cell_reads_(std::move(cell_reads)) {
    }

    detail::CellPrefetchSource
    MakeCellPrefetchSource(OpContext* ctx) const override {
        auto source = ChunkedColumn::MakeCellPrefetchSource(ctx);
        source.pin = [pin = std::move(source.pin), requests = pin_requests_](
                         OpContext* ctx, int64_t id, bool* waited) {
            requests->push_back({id});
            return pin(ctx, id, waited);
        };
        return source;
    }

    PinWrapper<Chunk*>
    GetChunk(milvus::OpContext* op_ctx, int64_t chunk_id) const override {
        pin_requests_->emplace_back(std::vector<int64_t>{chunk_id});
        return ChunkedColumn::GetChunk(op_ctx, chunk_id);
    }

    std::vector<PinWrapper<Chunk*>>
    GetAllChunks(milvus::OpContext* op_ctx) const override {
        std::vector<int64_t> cell_ids(num_chunks());
        std::iota(cell_ids.begin(), cell_ids.end(), 0);
        pin_requests_->push_back(std::move(cell_ids));
        return ChunkedColumn::GetAllChunks(op_ctx);
    }

    TakeCellAccess
    MakeTakeCellAccess(
        milvus::OpContext* op_ctx,
        const std::vector<int64_t>* batch_cell_ids = nullptr) const override {
        auto access = ChunkedColumn::MakeTakeCellAccess(op_ctx, batch_cell_ids);
        if (batch_cell_ids != nullptr) {
            if (!batch_cell_ids->empty()) {
                pin_requests_->push_back(*batch_cell_ids);
            }
            return TakeCellRead(
                [read_cell = std::move(std::get<TakeCellRead>(access)),
                 cell_reads = cell_reads_](int64_t cell_id) {
                    cell_reads->push_back(cell_id);
                    return read_cell(cell_id);
                });
        }
        auto pin_requests = pin_requests_;
        return TakeCellPin(
            [pin_cell = std::move(std::get<TakeCellPin>(access)),
             pin_requests = std::move(pin_requests)](int64_t chunk_id) {
                pin_requests->emplace_back(std::vector<int64_t>{chunk_id});
                return pin_cell(chunk_id);
            });
    }

 private:
    std::shared_ptr<std::vector<std::vector<int64_t>>> pin_requests_;
    std::shared_ptr<std::vector<int64_t>> cell_reads_;
};

class ScanCountingProxyChunkColumn : public ProxyChunkColumn {
 public:
    ScanCountingProxyChunkColumn(
        std::shared_ptr<ChunkedColumnGroup> group,
        FieldId field_id,
        const FieldMeta& field_meta,
        std::shared_ptr<std::vector<std::vector<int64_t>>> pin_requests,
        std::shared_ptr<std::vector<int64_t>> cell_reads)
        : ProxyChunkColumn(std::move(group), field_id, field_meta),
          pin_requests_(std::move(pin_requests)),
          cell_reads_(std::move(cell_reads)) {
    }

    detail::CellPrefetchSource
    MakeCellPrefetchSource(OpContext* ctx) const override {
        auto source = ProxyChunkColumn::MakeCellPrefetchSource(ctx);
        source.pin = [pin = std::move(source.pin), requests = pin_requests_](
                         OpContext* ctx, int64_t id, bool* waited) {
            requests->push_back({id});
            return pin(ctx, id, waited);
        };
        return source;
    }

    PinWrapper<Chunk*>
    GetChunk(milvus::OpContext* op_ctx, int64_t chunk_id) const override {
        pin_requests_->emplace_back(std::vector<int64_t>{chunk_id});
        return ProxyChunkColumn::GetChunk(op_ctx, chunk_id);
    }

    std::vector<PinWrapper<Chunk*>>
    GetAllChunks(milvus::OpContext* op_ctx) const override {
        std::vector<int64_t> cell_ids(num_chunks());
        std::iota(cell_ids.begin(), cell_ids.end(), 0);
        pin_requests_->push_back(std::move(cell_ids));
        return ProxyChunkColumn::GetAllChunks(op_ctx);
    }

    TakeCellAccess
    MakeTakeCellAccess(
        milvus::OpContext* op_ctx,
        const std::vector<int64_t>* batch_cell_ids = nullptr) const override {
        auto access =
            ProxyChunkColumn::MakeTakeCellAccess(op_ctx, batch_cell_ids);
        if (batch_cell_ids != nullptr) {
            if (!batch_cell_ids->empty()) {
                pin_requests_->push_back(*batch_cell_ids);
            }
            return TakeCellRead(
                [read_cell = std::move(std::get<TakeCellRead>(access)),
                 cell_reads = cell_reads_](int64_t cell_id) {
                    cell_reads->push_back(cell_id);
                    return read_cell(cell_id);
                });
        }
        auto pin_requests = pin_requests_;
        return TakeCellPin(
            [pin_cell = std::move(std::get<TakeCellPin>(access)),
             pin_requests = std::move(pin_requests)](int64_t chunk_id) {
                pin_requests->emplace_back(std::vector<int64_t>{chunk_id});
                return pin_cell(chunk_id);
            });
    }

 private:
    std::shared_ptr<std::vector<std::vector<int64_t>>> pin_requests_;
    std::shared_ptr<std::vector<int64_t>> cell_reads_;
};

class ScanCountingStringColumn : public ChunkedVariableColumn<std::string> {
 public:
    ScanCountingStringColumn(
        std::shared_ptr<cachinglayer::CacheSlot<Chunk>> slot,
        const FieldMeta& field_meta,
        std::shared_ptr<std::vector<std::vector<int64_t>>> pin_requests)
        : ChunkedVariableColumn<std::string>(std::move(slot), field_meta),
          pin_requests_(std::move(pin_requests)) {
    }

    detail::CellPrefetchSource
    MakeCellPrefetchSource(OpContext* ctx) const override {
        auto source =
            ChunkedVariableColumn<std::string>::MakeCellPrefetchSource(ctx);
        source.pin = [pin = std::move(source.pin), requests = pin_requests_](
                         OpContext* ctx, int64_t id, bool* waited) {
            requests->push_back({id});
            return pin(ctx, id, waited);
        };
        return source;
    }

    PinWrapper<Chunk*>
    GetChunk(milvus::OpContext* op_ctx, int64_t chunk_id) const override {
        pin_requests_->emplace_back(std::vector<int64_t>{chunk_id});
        return ChunkedVariableColumn<std::string>::GetChunk(op_ctx, chunk_id);
    }

    TakeCellAccess
    MakeTakeCellAccess(
        milvus::OpContext* op_ctx,
        const std::vector<int64_t>* batch_cell_ids = nullptr) const override {
        auto access = ChunkedVariableColumn<std::string>::MakeTakeCellAccess(
            op_ctx, batch_cell_ids);
        if (batch_cell_ids != nullptr) {
            if (!batch_cell_ids->empty()) {
                pin_requests_->push_back(*batch_cell_ids);
            }
            return access;
        }
        auto pin_requests = pin_requests_;
        return TakeCellPin(
            [pin_cell = std::move(std::get<TakeCellPin>(access)),
             pin_requests = std::move(pin_requests)](int64_t chunk_id) {
                pin_requests->emplace_back(std::vector<int64_t>{chunk_id});
                return pin_cell(chunk_id);
            });
    }

 private:
    std::shared_ptr<std::vector<std::vector<int64_t>>> pin_requests_;
};

ColumnFixture
CreateNullableArrayColumn(const std::vector<std::vector<int64_t>>& first_rows,
                          bool wrong_last_cell = false) {
    const auto num_cells = first_rows.size();
    FieldMeta field_meta(FieldName("array"),
                         FieldId(kTestFieldId),
                         DataType::ARRAY,
                         DataType::INT64,
                         /*nullable=*/true,
                         /*element_nullable=*/false,
                         std::nullopt);
    std::shared_ptr<std::vector<char>> wrong_cell_buffer;
    std::vector<std::unique_ptr<Chunk>> chunks;
    for (size_t i = 0; i < num_cells; ++i) {
        if (wrong_last_cell && i + 1 == num_cells) {
            const std::vector<bool> validity{true, false};
            wrong_cell_buffer = std::make_shared<std::vector<char>>(
                BuildChunkBuffer(2, &validity, true, i * 2, true));
            chunks.emplace_back(MakeFixedChunk(
                2, true, wrong_cell_buffer->data(), wrong_cell_buffer->size()));
        } else {
            // Each Cell has a valid INT64 array followed by a NULL row.
            ScalarFieldProto row;
            row.mutable_long_data()->mutable_data()->Add(first_rows[i].begin(),
                                                         first_rows[i].end());
            arrow::BinaryBuilder builder;
            EXPECT_TRUE(builder.Append(row.SerializeAsString()).ok());
            EXPECT_TRUE(builder.AppendNull().ok());
            std::shared_ptr<arrow::Array> array;
            EXPECT_TRUE(builder.Finish(&array).ok());
            chunks.push_back(create_chunk(field_meta, {array}));
        }
    }

    auto fetched = std::make_shared<FetchedCells>();
    auto translator = std::make_unique<CountingChunkTranslator>(
        std::vector<int64_t>(num_cells, 2),
        "cc_nullable_array_iface",
        std::move(chunks),
        fetched);
    auto slot = cachinglayer::Manager::GetInstance().CreateCacheSlot<Chunk>(
        std::move(translator), nullptr);
    auto column =
        MakeChunkedColumnBase(DataType::ARRAY, std::move(slot), field_meta);
    return {std::move(column),
            std::move(fetched),
            std::make_shared<std::vector<std::vector<int64_t>>>(),
            std::move(wrong_cell_buffer)};
}

// ARRAY lengths in input order; nullopt is a NULL row.
using ArrayLengths = std::vector<std::optional<int64_t>>;

// Reads lengths and checks that the batches cover the input once, in order.
ArrayLengths
CollectArrayLengths(const ColumnInterface& column,
                    const ColumnInterface::ArrayLengthRows& rows) {
    ArrayLengths lengths;
    column.ReadArrayLengths(
        nullptr, rows, [&](const ColumnInterface::ArrayLengthBatch& batch) {
            EXPECT_EQ(batch.out_pos, static_cast<int64_t>(lengths.size()));
            EXPECT_GT(batch.size, 0);
            EXPECT_TRUE(!batch.validity || column.IsNullable());
            for (int64_t i = 0; i < batch.size; ++i) {
                lengths.push_back(!batch.validity || batch.validity[i]
                                      ? std::optional<int64_t>(batch.lengths[i])
                                      : std::nullopt);
            }
        });
    return lengths;
}

ArrayLengths
ExpectedArrayLengths(const std::vector<int64_t>& rows_per_cell, bool nullable) {
    const auto total =
        std::accumulate(rows_per_cell.begin(), rows_per_cell.end(), int64_t{0});
    ArrayLengths lengths(total);
    for (int64_t row = 0; row < total; ++row) {
        if (!nullable || row % 5 != 3) {
            lengths[row] = row * 7 % 13;
        }
    }
    return lengths;
}

// A Raw ARRAY<INT64> column holding ExpectedArrayLengths: native list Cells
// (with NULL elements) when `native`, serialized-row Cells otherwise.
ColumnFixture
CreateArrayLengthColumn(const std::vector<int64_t>& rows_per_cell,
                        bool nullable,
                        bool native) {
    FieldMeta field_meta(FieldName("s[array]"),
                         FieldId(kTestFieldId),
                         DataType::ARRAY,
                         DataType::INT64,
                         nullable,
                         /*element_nullable=*/native,
                         std::nullopt);
    EXPECT_EQ(field_meta.is_native_list_array(), native);
    const auto lengths = ExpectedArrayLengths(rows_per_cell, nullable);
    std::vector<std::unique_ptr<Chunk>> chunks;
    int64_t row = 0;
    for (const auto rows : rows_per_cell) {
        std::shared_ptr<arrow::Array> array;
        if (native) {
            auto builder = storage::CreateArrowBuilder(field_meta);
            auto* lists = dynamic_cast<arrow::ListBuilder*>(builder.get());
            EXPECT_NE(lists, nullptr);
            auto* values =
                dynamic_cast<arrow::Int64Builder*>(lists->value_builder());
            EXPECT_NE(values, nullptr);
            for (int64_t i = 0; i < rows; ++i, ++row) {
                if (!lengths[row]) {
                    EXPECT_TRUE(lists->AppendNull().ok());
                    continue;
                }
                EXPECT_TRUE(lists->Append().ok());
                for (int64_t k = 0; k < *lengths[row]; ++k) {
                    EXPECT_TRUE(
                        (k % 3 == 1 ? values->AppendNull() : values->Append(k))
                            .ok());
                }
            }
            EXPECT_TRUE(builder->Finish(&array).ok());
        } else {
            arrow::BinaryBuilder builder;
            for (int64_t i = 0; i < rows; ++i, ++row) {
                if (!lengths[row]) {
                    EXPECT_TRUE(builder.AppendNull().ok());
                    continue;
                }
                ScalarFieldProto value;
                for (int64_t k = 0; k < *lengths[row]; ++k) {
                    value.mutable_long_data()->add_data(k);
                }
                EXPECT_TRUE(builder.Append(value.SerializeAsString()).ok());
            }
            EXPECT_TRUE(builder.Finish(&array).ok());
        }
        chunks.push_back(create_chunk(field_meta, {array}));
    }
    auto fetched = std::make_shared<FetchedCells>();
    auto translator = std::make_unique<CountingChunkTranslator>(
        rows_per_cell,
        fmt::format("cc_array_lengths_{}_{}", native, nullable),
        std::move(chunks),
        fetched);
    auto slot = cachinglayer::Manager::GetInstance().CreateCacheSlot<Chunk>(
        std::move(translator), nullptr);
    return {MakeChunkedColumnBase(DataType::ARRAY, std::move(slot), field_meta),
            std::move(fetched),
            std::make_shared<std::vector<std::vector<int64_t>>>(),
            nullptr};
}

struct ChunkedColumnFactory {
    static ColumnFixture
    Create(const ColumnSpec& spec) {
        const auto n = spec.rows_per_chunk.size();
        auto buffers = std::make_shared<std::vector<std::vector<char>>>(n);
        std::vector<std::unique_ptr<Chunk>> chunks;
        chunks.reserve(n);
        int64_t start_logical_offset = 0;
        for (size_t i = 0; i < n; ++i) {
            (*buffers)[i] = BuildChunkBuffer(
                spec.rows_per_chunk[i],
                spec.valid_patterns.empty() ? nullptr : &spec.valid_patterns[i],
                spec.nullable,
                start_logical_offset,
                spec.dense_nullable_payload);
            chunks.push_back(MakeFixedChunk(spec.rows_per_chunk[i],
                                            spec.nullable,
                                            (*buffers)[i].data(),
                                            (*buffers)[i].size()));
            start_logical_offset += spec.rows_per_chunk[i];
        }
        auto fetched = std::make_shared<FetchedCells>();
        auto translator = std::make_unique<CountingChunkTranslator>(
            spec.rows_per_chunk, "cc_iface", std::move(chunks), fetched);
        auto fm = MakeTestFieldMeta(spec);
        auto slot = cachinglayer::Manager::GetInstance().CreateCacheSlot<Chunk>(
            std::move(translator), nullptr);
        auto pin_requests =
            std::make_shared<std::vector<std::vector<int64_t>>>();
        auto cell_reads = std::make_shared<std::vector<int64_t>>();
        auto column = std::make_shared<ScanCountingChunkedColumn>(
            std::move(slot), fm, pin_requests, cell_reads);
        return {std::static_pointer_cast<ChunkStorage>(column),
                std::move(fetched),
                std::move(pin_requests),
                std::static_pointer_cast<void>(buffers),
                nullptr,
                std::move(cell_reads)};
    }
};

struct ProxyChunkColumnFactory {
    static ColumnFixture
    Create(const ColumnSpec& spec) {
        const auto n = spec.rows_per_chunk.size();
        auto buffers = std::make_shared<std::vector<std::vector<char>>>(n);
        std::vector<std::unique_ptr<GroupChunk>> group_chunks;
        group_chunks.reserve(n);
        int64_t start_logical_offset = 0;
        for (size_t i = 0; i < n; ++i) {
            (*buffers)[i] = BuildChunkBuffer(
                spec.rows_per_chunk[i],
                spec.valid_patterns.empty() ? nullptr : &spec.valid_patterns[i],
                spec.nullable,
                start_logical_offset,
                spec.dense_nullable_payload);
            std::shared_ptr<Chunk> chunk =
                MakeFixedChunk(spec.rows_per_chunk[i],
                               spec.nullable,
                               (*buffers)[i].data(),
                               (*buffers)[i].size());
            std::unordered_map<FieldId, std::shared_ptr<Chunk>> fields;
            fields[FieldId(kTestFieldId)] = std::move(chunk);
            group_chunks.push_back(std::make_unique<GroupChunk>(fields));
            start_logical_offset += spec.rows_per_chunk[i];
        }
        auto fetched = std::make_shared<FetchedCells>();
        auto translator = std::make_unique<CountingGroupChunkTranslator>(
            /*num_fields=*/1,
            spec.rows_per_chunk,
            "pcc_iface",
            std::move(group_chunks),
            fetched);
        auto group =
            std::make_shared<ChunkedColumnGroup>(std::move(translator));
        auto fm = MakeTestFieldMeta(spec);
        auto pin_requests =
            std::make_shared<std::vector<std::vector<int64_t>>>();
        auto cell_reads = std::make_shared<std::vector<int64_t>>();
        auto column = std::make_shared<ScanCountingProxyChunkColumn>(
            group, FieldId(kTestFieldId), fm, pin_requests, cell_reads);
        return {std::static_pointer_cast<ChunkStorage>(column),
                std::move(fetched),
                std::move(pin_requests),
                std::static_pointer_cast<void>(buffers),
                std::move(group),
                std::move(cell_reads)};
    }
};

struct ChunkedVectorArrayColumnFactory {
    static VectorArrayColumnFixture
    Create() {
        auto buffers = std::make_shared<std::vector<std::vector<char>>>(1);
        (*buffers)[0] = BuildNullableVectorArrayChunkBuffer();
        std::vector<std::unique_ptr<Chunk>> chunks;
        chunks.push_back(
            MakeVectorArrayChunk((*buffers)[0].data(), (*buffers)[0].size()));

        auto translator = std::make_unique<TestChunkTranslator>(
            std::vector<int64_t>{kVectorArrayRows},
            "cc_vector_array_iface",
            std::move(chunks));
        FieldMeta fm(FieldName("va"),
                     FieldId(kVectorArrayFieldId),
                     DataType::VECTOR_ARRAY,
                     DataType::VECTOR_FLOAT,
                     kVectorArrayDim,
                     knowhere::metric::L2,
                     /*nullable=*/true,
                     /*element_nullable=*/false);
        auto slot = cachinglayer::Manager::GetInstance().CreateCacheSlot<Chunk>(
            std::move(translator), nullptr);
        auto column =
            MakeChunkedColumnBase(DataType::VECTOR_ARRAY, std::move(slot), fm);
        return {column, std::static_pointer_cast<void>(buffers)};
    }
};

struct ProxyVectorArrayColumnFactory {
    static VectorArrayColumnFixture
    Create() {
        auto buffers = std::make_shared<std::vector<std::vector<char>>>(1);
        (*buffers)[0] = BuildNullableVectorArrayChunkBuffer();
        std::unordered_map<FieldId, std::shared_ptr<Chunk>> fields;
        fields[FieldId(kVectorArrayFieldId)] =
            MakeVectorArrayChunk((*buffers)[0].data(), (*buffers)[0].size());

        std::vector<std::unique_ptr<GroupChunk>> group_chunks;
        group_chunks.push_back(std::make_unique<GroupChunk>(fields));
        auto translator = std::make_unique<TestGroupChunkTranslator>(
            /*num_fields=*/1,
            std::vector<int64_t>{kVectorArrayRows},
            "pcc_vector_array_iface",
            std::move(group_chunks));
        auto group =
            std::make_shared<ChunkedColumnGroup>(std::move(translator));
        FieldMeta fm(FieldName("va"),
                     FieldId(kVectorArrayFieldId),
                     DataType::VECTOR_ARRAY,
                     DataType::VECTOR_FLOAT,
                     kVectorArrayDim,
                     knowhere::metric::L2,
                     /*nullable=*/true,
                     /*element_nullable=*/false);
        auto column = std::make_shared<ProxyChunkColumn>(
            group, FieldId(kVectorArrayFieldId), fm);
        return {std::static_pointer_cast<ChunkStorage>(column),
                std::static_pointer_cast<void>(buffers)};
    }
};

bool
IsScanRowValid(const ColumnInterface::ScanBatch& batch, int64_t offset) {
    return !batch.validity || batch.validity[offset];
}

}  // namespace

template <typename Factory>
class ColumnInterfaceTest : public ::testing::Test {};

using Factories =
    ::testing::Types<ChunkedColumnFactory, ProxyChunkColumnFactory>;
TYPED_TEST_SUITE(ColumnInterfaceTest, Factories);

TEST(ColumnInterfaceTest, RowPrefixRequiresCoverageFromSegmentZero) {
    for (const int64_t first : {0, 2}) {
        auto bytes = BuildChunkBuffer(3, nullptr, false, first);
        std::vector<std::unique_ptr<Chunk>> chunks;
        chunks.push_back(MakeFixedChunk(3, false, bytes.data(), bytes.size()));
        auto translator = std::make_unique<TestChunkTranslator>(
            std::vector<int64_t>{3},
            "row_prefix_" + std::to_string(first),
            std::move(chunks));
        auto* meta = static_cast<segcore::storagev1translator::CTMeta*>(
            translator->meta());
        meta->num_rows_until_chunk_ = {first, first + 3};
        auto slot = cachinglayer::Manager::GetInstance().CreateCacheSlot<Chunk>(
            std::move(translator), nullptr);
        ChunkedColumn column(
            std::move(slot),
            MakeTestFieldMeta({{3}, {}, false, DataType::INT32}));
        EXPECT_TRUE(column.CoversRowPrefix(nullptr, 0));
        EXPECT_EQ(column.CoversRowPrefix(nullptr, 3), first == 0);
        EXPECT_FALSE(column.CoversRowPrefix(nullptr, 6));
        EXPECT_FALSE(column.CellsLoaded(&first, 1));
        auto options = ScanOptions::ForData(1, TargetType::None);
        options.prefetch = true;
        auto cursor = column.Scan(nullptr, options);
        EXPECT_EQ(cursor != nullptr, first == 0);
        EXPECT_TRUE(column.CellsLoaded(&first, 1));
    }
}

TYPED_TEST(ColumnInterfaceTest, BuildValidRowIdsBuildsFullMapping) {
    ColumnSpec spec{{5, 3, 4},
                    {{true, false, true, true, false},
                     {false, false, false},
                     {true, true, true, true}},
                    true};

    auto fx = TypeParam::Create(spec);
    EXPECT_TRUE(fx.fetched->Snapshot().empty());

    fx.column->BuildValidRowIds(nullptr);
    EXPECT_EQ(fx.fetched->Snapshot().size(), 3u);
    EXPECT_EQ(fx.fetched->Snapshot().count(0), 1u);
    EXPECT_EQ(fx.fetched->Snapshot().count(1), 1u);
    EXPECT_EQ(fx.fetched->Snapshot().count(2), 1u);

    EXPECT_EQ(fx.column->GetValidCountInChunk(0), 3);
    EXPECT_EQ(fx.column->GetValidCountInChunk(1), 0);
    EXPECT_EQ(fx.column->GetValidCountInChunk(2), 4);

    const auto& m = fx.column->GetOffsetMapping();
    EXPECT_TRUE(m.IsEnabled());
    EXPECT_EQ(m.GetTotalCount(), 12);
    EXPECT_EQ(m.GetValidCount(), 7);
    EXPECT_EQ(m.GetPhysicalOffset(0), 0);
    EXPECT_EQ(m.GetPhysicalOffset(2), 1);
    EXPECT_EQ(m.GetPhysicalOffset(3), 2);
    EXPECT_EQ(m.GetPhysicalOffset(1), -1);
    EXPECT_EQ(m.GetPhysicalOffset(4), -1);
    EXPECT_EQ(m.GetPhysicalOffset(8), 3);
    EXPECT_EQ(m.GetPhysicalOffset(9), 4);
    EXPECT_EQ(m.GetPhysicalOffset(10), 5);
    EXPECT_EQ(m.GetPhysicalOffset(11), 6);
}

TYPED_TEST(ColumnInterfaceTest, GetterPinPolicyPreservesScalarLifetime) {
    using Policy = GetterPinPolicy;
    for (const auto policy : {Policy::Cache, Policy::Transient, Policy::Auto}) {
        auto fx = TypeParam::Create({{2, 2}, {}, false, DataType::INT32});
        const int64_t row = 3;
        {
            EXPECT_THROW(ColumnGetter<double>(nullptr, *fx.column, policy),
                         SegcoreError);
            ColumnGetter<int32_t> getter(nullptr, *fx.column, policy);
            EXPECT_TRUE(fx.fetched->Snapshot().empty());
            if (policy == Policy::Transient) {
                EXPECT_THROW(getter.Get(row), SegcoreError);
            } else {
                EXPECT_EQ(getter.Get(row), 3);
            }
            EXPECT_EQ(getter.GetOwn(row), 3);
            EXPECT_THROW(getter.GetOwn(-1), SegcoreError);
            EXPECT_THROW(getter.GetOwn(4), SegcoreError);
            if (fx.group) {
                fx.group->ManualEvictCache();
            } else {
                fx.column->ManualEvictCache();
            }
            EXPECT_EQ(fx.column->CellsLoaded(&row, 1), policy == Policy::Cache);
            EXPECT_EQ(fx.fetched->Snapshot().size(), 1u);
        }
    }
}

TYPED_TEST(ColumnInterfaceTest, CellsLoadedDoesNotFetchCells) {
    ColumnSpec spec{{5, 3, 4}, {}, /*nullable=*/false};
    auto fx = TypeParam::Create(spec);

    const int64_t offsets[] = {0, 6};

    EXPECT_FALSE(fx.column->CellsLoaded(offsets, std::size(offsets)));
    EXPECT_TRUE(fx.fetched->Snapshot().empty());
}

TYPED_TEST(ColumnInterfaceTest, CellsLoadedTracksFetchedCells) {
    ColumnSpec spec{{5, 3, 4}, {}, /*nullable=*/false};
    auto fx = TypeParam::Create(spec);

    const int64_t chunk0_offsets[] = {0, 4};
    const int64_t chunk1_offsets[] = {6};
    const int64_t mixed_offsets[] = {0, 6};

    std::vector<int32_t> values(std::size(chunk1_offsets));
    fx.column->BulkVectorValueAt(nullptr,
                                 values.data(),
                                 chunk1_offsets,
                                 kElementSize,
                                 std::size(chunk1_offsets));

    EXPECT_TRUE(
        fx.column->CellsLoaded(chunk1_offsets, std::size(chunk1_offsets)));
    EXPECT_FALSE(
        fx.column->CellsLoaded(chunk0_offsets, std::size(chunk0_offsets)));
    EXPECT_FALSE(
        fx.column->CellsLoaded(mixed_offsets, std::size(mixed_offsets)));
    EXPECT_EQ(fx.fetched->Snapshot().size(), 1u);
    EXPECT_EQ(fx.fetched->Snapshot().count(1), 1u);
}

TYPED_TEST(ColumnInterfaceTest, BuildValidRowIdsNonNullableIsNoop) {
    ColumnSpec spec{{5, 5}, {}, /*nullable=*/false};
    auto fx = TypeParam::Create(spec);

    fx.column->BuildValidRowIds(nullptr);

    EXPECT_FALSE(fx.column->GetOffsetMapping().IsEnabled());
    EXPECT_EQ(fx.column->GetValidCountInChunk(0), 5);
    EXPECT_TRUE(fx.fetched->Snapshot().empty());
}

TYPED_TEST(ColumnInterfaceTest,
           BulkIsValidWithoutOffsetsTraversesNullableColumn) {
    ColumnSpec spec{{3, 2},
                    {{true, false, true}, {false, true}},
                    /*nullable=*/true};
    auto fx = TypeParam::Create(spec);

    std::vector<std::pair<size_t, bool>> validity;
    fx.column->BulkIsValid(
        nullptr,
        [&](bool valid, size_t offset) {
            validity.emplace_back(offset, valid);
        },
        nullptr,
        0);

    EXPECT_EQ(validity,
              (std::vector<std::pair<size_t, bool>>{
                  {0, true},
                  {1, false},
                  {2, true},
                  {3, false},
                  {4, true},
              }));
}

TYPED_TEST(ColumnInterfaceTest,
           BulkVectorValueAtDefaultsToLogicalOffsetsForNullableColumn) {
    ColumnSpec spec{{5, 3, 4},
                    {{true, false, true, true, false},
                     {false, false, false},
                     {true, true, true, true}},
                    true};
    auto fx = TypeParam::Create(spec);

    const int64_t offsets[] = {0, 2, 3, 8, 11};
    std::vector<int32_t> values(std::size(offsets));
    fx.column->BulkVectorValueAt(
        nullptr, values.data(), offsets, kElementSize, std::size(offsets));

    EXPECT_EQ(values, (std::vector<int32_t>{0, 2, 3, 8, 11}));
    EXPECT_FALSE(fx.column->GetOffsetMapping().IsEnabled());
    EXPECT_TRUE(fx.column->GetValidData().empty());
    EXPECT_EQ(fx.fetched->Snapshot().size(), 2u);
    EXPECT_EQ(fx.fetched->Snapshot().count(0), 1u);
    EXPECT_EQ(fx.fetched->Snapshot().count(2), 1u);
}

TYPED_TEST(ColumnInterfaceTest,
           BulkValueAtDefaultsToLogicalOffsetsForNullableColumn) {
    ColumnSpec spec{{5, 3, 4},
                    {{true, false, true, true, false},
                     {false, false, false},
                     {true, true, true, true}},
                    true};
    auto fx = TypeParam::Create(spec);

    const int64_t offsets[] = {0, 2, 3, 8, 11};
    std::vector<int32_t> values;
    fx.column->BulkValueAt(
        nullptr,
        [&](const char* value, size_t i) {
            int32_t decoded = 0;
            std::memcpy(&decoded, value, sizeof(decoded));
            values.push_back(decoded);
        },
        offsets,
        std::size(offsets));

    EXPECT_EQ(values, (std::vector<int32_t>{0, 2, 3, 8, 11}));
    EXPECT_FALSE(fx.column->GetOffsetMapping().IsEnabled());
    EXPECT_TRUE(fx.column->GetValidData().empty());
}

TYPED_TEST(ColumnInterfaceTest, BulkVectorValueAtLogicalOffsetRejectsNullRow) {
    ColumnSpec spec{{5}, {{true, false, true, true, false}}, true};
    auto fx = TypeParam::Create(spec);

    const int64_t null_offset[] = {1};
    int32_t value = 0;
    EXPECT_THROW(fx.column->BulkVectorValueAt(
                     nullptr, &value, null_offset, kElementSize, 1),
                 std::exception);
    EXPECT_FALSE(fx.column->GetOffsetMapping().IsEnabled());
}

template <typename Factory>
class VectorArrayColumnInterfaceTest : public ::testing::Test {};

using VectorArrayFactories = ::testing::Types<ChunkedVectorArrayColumnFactory,
                                              ProxyVectorArrayColumnFactory>;
TYPED_TEST_SUITE(VectorArrayColumnInterfaceTest, VectorArrayFactories);

TYPED_TEST(VectorArrayColumnInterfaceTest,
           BulkVectorArrayAtUsesLogicalOffsetsForNullableRows) {
    auto fx = TypeParam::Create();

    const int64_t offsets[] = {0, 2, 3};
    std::vector<VectorFieldProto> values(std::size(offsets));
    fx.column->BulkVectorArrayAt(
        nullptr,
        [&](VectorFieldProto&& value, size_t i) {
            values[i] = std::move(value);
        },
        offsets,
        std::size(offsets));

    ASSERT_EQ(values[0].float_vector().data().size(), 2);
    EXPECT_FLOAT_EQ(values[0].float_vector().data(0), 1.0F);
    EXPECT_FLOAT_EQ(values[0].float_vector().data(1), 2.0F);
    EXPECT_EQ(values[1].float_vector().data().size(), 0);
    ASSERT_EQ(values[2].float_vector().data().size(), 4);
    EXPECT_FLOAT_EQ(values[2].float_vector().data(0), 3.0F);
    EXPECT_FLOAT_EQ(values[2].float_vector().data(1), 4.0F);
    EXPECT_FLOAT_EQ(values[2].float_vector().data(2), 5.0F);
    EXPECT_FLOAT_EQ(values[2].float_vector().data(3), 6.0F);

    bool valid = true;
    fx.column->BulkIsValid(
        nullptr,
        [&](bool is_valid, size_t) { valid = is_valid; },
        offsets + 1,
        1);
    EXPECT_TRUE(valid);

    const int64_t null_offset[] = {1};
    EXPECT_THROW(
        fx.column->BulkVectorArrayAt(
            nullptr, [](VectorFieldProto&&, size_t) {}, null_offset, 1),
        std::exception);
}

TYPED_TEST(VectorArrayColumnInterfaceTest,
           DataScanReturnsLogicalVectorArrayViews) {
    auto fx = TypeParam::Create();

    auto cursor =
        fx.column->Scan(nullptr,
                        ColumnInterface::ScanOptions::ForData(
                            0, ColumnInterface::TargetType::VectorArrayView));
    ASSERT_NE(cursor, nullptr);

    ColumnInterface::ScanBatch batch;
    ASSERT_TRUE(cursor->Next(
        4, ColumnInterface::ScanReadMode::DataAndValidity, &batch));
    EXPECT_EQ(batch.row_id_start, 0);
    EXPECT_EQ(batch.size, 4);
    EXPECT_EQ(batch.values.target_type,
              ColumnInterface::TargetType::VectorArrayView);

    const auto* views = batch.values.data_as<VectorArrayView>();
    EXPECT_EQ(views[0].length(), 1);
    EXPECT_EQ(views[2].length(), 0);
    EXPECT_EQ(views[3].length(), 2);
    EXPECT_TRUE(IsScanRowValid(batch, 0));
    EXPECT_FALSE(IsScanRowValid(batch, 1));
    EXPECT_TRUE(IsScanRowValid(batch, 2));
    EXPECT_TRUE(IsScanRowValid(batch, 3));
}

TYPED_TEST(VectorArrayColumnInterfaceTest,
           ValidityOnlyScanUsesColumnTypeWithoutBuildingValues) {
    auto fx = TypeParam::Create();

    auto cursor = fx.column->Scan(nullptr,
                                  ColumnInterface::ScanOptions::ForData(
                                      0, ColumnInterface::TargetType::None));
    ASSERT_NE(cursor, nullptr);

    ColumnInterface::ScanBatch batch;
    ASSERT_TRUE(
        cursor->Next(2, ColumnInterface::ScanReadMode::ValidityOnly, &batch));
    EXPECT_TRUE(batch.values.empty());
    EXPECT_EQ(batch.size, 2);
    EXPECT_TRUE(IsScanRowValid(batch, 0));
    EXPECT_FALSE(IsScanRowValid(batch, 1));
    ASSERT_NE(batch.owner, nullptr);

    ASSERT_TRUE(
        cursor->Next(2, ColumnInterface::ScanReadMode::ValidityOnly, &batch));
    EXPECT_EQ(batch.row_id_start, 2);
    EXPECT_EQ(batch.size, 2);
    EXPECT_TRUE(IsScanRowValid(batch, 0));
    EXPECT_TRUE(IsScanRowValid(batch, 1));
    ASSERT_NE(batch.owner, nullptr);
}

TYPED_TEST(VectorArrayColumnInterfaceTest,
           DataScanRejectsMismatchedTargetType) {
    auto fx = TypeParam::Create();

    EXPECT_THROW(fx.column->Scan(nullptr,
                                 ColumnInterface::ScanOptions::ForData(
                                     0, ColumnInterface::TargetType::Int32)),
                 std::exception);
}

TYPED_TEST(ColumnInterfaceTest, RawFormatScanDoesNotSupportUnaryRowIds) {
    ColumnSpec spec{{5}, {{true, false, true, true, false}}, true};
    spec.data_type = DataType::INT32;
    auto fx = TypeParam::Create(spec);

    proto::plan::GenericValue value;
    value.set_int64_val(3);
    auto options = ColumnInterface::ScanOptions::ForUnary(
        0, proto::plan::OpType::Equal, value);

    EXPECT_FALSE(fx.column->SupportsScanPushdown(options));
    EXPECT_EQ(fx.column->Scan(nullptr, options), nullptr);
}

TYPED_TEST(ColumnInterfaceTest, RawFormatScanDoesNotSupportBinaryRangeRowIds) {
    ColumnSpec spec{{5}, {{true, false, true, true, false}}, true};
    spec.data_type = DataType::INT32;
    auto fx = TypeParam::Create(spec);

    proto::plan::GenericValue lower;
    proto::plan::GenericValue upper;
    lower.set_int64_val(1);
    upper.set_int64_val(10);
    auto options = ColumnInterface::ScanOptions::ForBinaryRange(
        0, lower, true, upper, true);

    EXPECT_FALSE(fx.column->SupportsScanPushdown(options));
    EXPECT_EQ(fx.column->Scan(nullptr, options), nullptr);
}

TYPED_TEST(ColumnInterfaceTest, FixedWidthDataScanReturnsNaturalChunkBatches) {
    ColumnSpec spec{{3, 2},
                    {{true, false, true}, {false, true}},
                    /*nullable=*/true};
    spec.data_type = DataType::INT32;
    spec.dense_nullable_payload = true;
    auto fx = TypeParam::Create(spec);

    auto cursor = fx.column->Scan(nullptr,
                                  ColumnInterface::ScanOptions::ForData(
                                      1, ColumnInterface::TargetType::Int32));
    ASSERT_NE(cursor, nullptr);
    EXPECT_TRUE(fx.pin_requests->empty());
    EXPECT_TRUE(fx.fetched->Snapshot().empty());

    ColumnInterface::ScanBatch batch;
    ASSERT_TRUE(cursor->Next(
        4, ColumnInterface::ScanReadMode::DataAndValidity, &batch));
    EXPECT_EQ(batch.row_id_start, 1);
    EXPECT_EQ(batch.size, 2);
    ASSERT_FALSE(batch.values.empty());
    EXPECT_EQ(batch.values.target_type, ColumnInterface::TargetType::Int32);
    EXPECT_EQ(batch.values.data_as<int32_t>()[1], 2);
    EXPECT_FALSE(IsScanRowValid(batch, 0));
    EXPECT_TRUE(IsScanRowValid(batch, 1));
    ASSERT_TRUE(cursor->Next(
        2, ColumnInterface::ScanReadMode::DataAndValidity, &batch));
    EXPECT_EQ(batch.row_id_start, 3);
    EXPECT_EQ(batch.size, 2);
    EXPECT_EQ(batch.values.data_as<int32_t>()[1], 4);
    EXPECT_FALSE(IsScanRowValid(batch, 0));
    EXPECT_TRUE(IsScanRowValid(batch, 1));

    EXPECT_EQ(fx.pin_requests->size(), 2u);
    EXPECT_EQ((*fx.pin_requests)[0], (std::vector<int64_t>{0}));
    EXPECT_EQ((*fx.pin_requests)[1], (std::vector<int64_t>{1}));
    EXPECT_EQ(fx.fetched->Snapshot(), (std::set<cachinglayer::cid_t>{0, 1}));
}

TYPED_TEST(ColumnInterfaceTest, UngroupedPrefetchWarmsBeforeDemandPins) {
    ColumnSpec spec{{3, 2},
                    {{true, false, true}, {false, true}},
                    /*nullable=*/true};
    spec.data_type = DataType::INT32;
    spec.dense_nullable_payload = true;
    auto fx = TypeParam::Create(spec);

    // Without prefetch, creation loads nothing.
    auto plain = fx.column->Scan(nullptr,
                                 ColumnInterface::ScanOptions::ForData(
                                     0, ColumnInterface::TargetType::Int32));
    ASSERT_NE(plain, nullptr);
    EXPECT_TRUE(fx.fetched->Snapshot().empty());

    auto cursor =
        fx.column->Scan(nullptr,
                        ColumnInterface::ScanOptions::ForData(
                            0,
                            ColumnInterface::TargetType::Int32,
                            ColumnInterface::ScanPinPolicy::ResultOwned,
                            /*prefetch=*/true));
    ASSERT_NE(cursor, nullptr);
    EXPECT_EQ(fx.fetched->Snapshot(), (std::set<cachinglayer::cid_t>{0, 1}));
    // Warmup loads cells but does not retain pins; reads still pin per Cell.
    EXPECT_TRUE(fx.pin_requests->empty());

    ColumnInterface::ScanBatch batch;
    ASSERT_TRUE(cursor->Next(
        5, ColumnInterface::ScanReadMode::DataAndValidity, &batch));
    EXPECT_EQ(batch.row_id_start, 0);
    EXPECT_EQ(batch.size, 3);
    EXPECT_EQ(fx.pin_requests->size(), 1u);
    EXPECT_EQ(fx.pin_requests->front(), (std::vector<int64_t>{0}));

    ASSERT_TRUE(cursor->Next(
        2, ColumnInterface::ScanReadMode::DataAndValidity, &batch));
    EXPECT_EQ(batch.row_id_start, 3);
    EXPECT_EQ(batch.size, 2);
    EXPECT_EQ(fx.pin_requests->size(), 2u);
    EXPECT_EQ(fx.pin_requests->back(), (std::vector<int64_t>{1}));
}

TYPED_TEST(ColumnInterfaceTest, LogicalPrefetchRespectsStartAndValidity) {
    using Filter = detail::ColumnFilter;
    for (const bool need_validity : {false, true}) {
        ColumnSpec spec{{2, 3, 2},
                        {{true, true}, {true, false, true}, {false, true}},
                        /*nullable=*/true,
                        DataType::INT32,
                        /*dense_nullable_payload=*/true};
        auto fx = TypeParam::Create(spec);
        std::vector<int64_t> checked;
        auto options = ScanOptions::ForData(7, TargetType::None);
        options.prefetch = true;
        options.filter = std::make_shared<Filter>(
            Filter::MetricsSource::PreloadedStatistics,
            [&checked](int64_t id) {
                checked.push_back(id);
                return id == 1;
            },
            need_validity);
        ASSERT_NE(fx.column->Scan(nullptr, options), nullptr);
        EXPECT_TRUE(fx.fetched->Snapshot().empty());

        // Opening and discarding a cursor warms the suffix without reading a
        // batch.
        options.start_offset = 3;
        ASSERT_NE(fx.column->Scan(nullptr, options), nullptr);
        EXPECT_TRUE(fx.pin_requests->empty());
        EXPECT_EQ(checked,
                  (need_validity ? std::vector<int64_t>{}
                                 : std::vector<int64_t>{1, 2}));
        EXPECT_EQ(fx.fetched->Snapshot(),
                  (need_validity ? std::set<cachinglayer::cid_t>{1, 2}
                                 : std::set<cachinglayer::cid_t>{2}));
    }
}

TYPED_TEST(ColumnInterfaceTest, GroupedScanPrefetchUsesTheBackgroundPool) {
    auto pool = GetPrefetchThreadPool();
    const auto threads = pool->numThreads();
    SetPrefetchThreadPoolSize(1);
    auto restore =
        folly::makeGuard([&] { SetPrefetchThreadPoolSize(threads); });
    std::promise<void> entered, release;
    auto gate = release.get_future();
    pool->add([&] {
        entered.set_value();
        gate.wait();
    });
    entered.get_future().wait();
    auto release_worker = folly::makeGuard([&] { release.set_value(); });

    ColumnSpec spec{{3, 2}, {}, /*nullable=*/false, DataType::INT32};
    auto fx = TypeParam::Create(spec);
    auto options = ColumnInterface::ScanOptions::ForData(
        0, ColumnInterface::TargetType::Int32);
    options.prefetch = true;
    options.prefetch_group = 42;
    auto cursor = fx.column->Scan(nullptr, options);
    ASSERT_NE(cursor, nullptr);
    EXPECT_TRUE(fx.fetched->Snapshot().empty());

    release_worker.dismiss();
    release.set_value();
    ASSERT_TRUE(fx.fetched->WaitFor({0, 1}));
    ColumnInterface::ScanBatch batch;
    ASSERT_TRUE(cursor->Next(
        3, ColumnInterface::ScanReadMode::DataAndValidity, &batch));
    EXPECT_EQ(batch.size, 3);
    EXPECT_EQ(batch.values.data_as<int32_t>()[0], 0);
}

TYPED_TEST(ColumnInterfaceTest,
           UngroupedScanPrefetchFailureDoesNotBlockDemandOrCacheUnknownCell) {
    ColumnSpec spec{{2, 2}, {}, /*nullable=*/false, DataType::INT32};
    for (const bool recover_on_demand : {true, false}) {
        SCOPED_TRACE(recover_on_demand);
        auto fx = TypeParam::Create(spec);
        int cell0_calls = 0;
        int cell1_calls = 0;
        auto filter = std::make_shared<const detail::ColumnFilter>(
            detail::ColumnFilter::MetricsSource::PreloadedStatistics,
            [&](int64_t id) {
                if (id == 0) {
                    ++cell0_calls;
                    return false;
                }
                ++cell1_calls;
                if (cell1_calls == 1 ||
                    (!recover_on_demand && cell1_calls == 2)) {
                    throw SegcoreError(ErrorCode::FileReadFailed,
                                       "injected filter stats failure");
                }
                return !recover_on_demand;
            });

        auto options = ColumnInterface::ScanOptions::ForData(
            0,
            ColumnInterface::TargetType::Int32,
            ColumnInterface::ScanPinPolicy::CursorOwned,
            /*prefetch=*/true);
        options.prefetch_group = 0;
        options.filter = filter;

        auto cursor = fx.column->Scan(nullptr, options);
        ASSERT_NE(cursor, nullptr);
        EXPECT_EQ(cell0_calls, 1);
        EXPECT_EQ(cell1_calls, 1);
        EXPECT_TRUE(fx.fetched->Snapshot().empty());

        ColumnInterface::ScanBatch batch;
        ASSERT_TRUE(cursor->Next(
            2, ColumnInterface::ScanReadMode::DataAndValidity, &batch));
        EXPECT_FALSE(batch.data_skipped);
        EXPECT_EQ(batch.row_id_start, 0);
        EXPECT_EQ(batch.size, 2);
        EXPECT_EQ(batch.values.data_as<int32_t>()[0], 0);
        EXPECT_EQ(batch.values.data_as<int32_t>()[1], 1);
        EXPECT_EQ(cell0_calls, 1);
        EXPECT_EQ(cell1_calls, 1);

        if (recover_on_demand) {
            ASSERT_TRUE(cursor->Next(
                2, ColumnInterface::ScanReadMode::DataAndValidity, &batch));
            EXPECT_FALSE(batch.data_skipped);
            EXPECT_EQ(batch.row_id_start, 2);
            EXPECT_EQ(batch.size, 2);
            EXPECT_EQ(batch.values.data_as<int32_t>()[0], 2);
            EXPECT_EQ(batch.values.data_as<int32_t>()[1], 3);
            EXPECT_EQ(cell1_calls, 2);
            EXPECT_EQ(*fx.pin_requests,
                      (std::vector<std::vector<int64_t>>{{0}, {1}}));
        } else {
            try {
                cursor->Next(
                    2, ColumnInterface::ScanReadMode::DataAndValidity, &batch);
                FAIL() << "demand scan should report FileReadFailed";
            } catch (const SegcoreError& error) {
                EXPECT_EQ(error.get_error_code(), ErrorCode::FileReadFailed);
            }
            EXPECT_EQ(cell1_calls, 2);
            EXPECT_EQ(cursor->Position(), 2);

            ASSERT_TRUE(cursor->Next(
                2, ColumnInterface::ScanReadMode::DataAndValidity, &batch));
            EXPECT_TRUE(batch.data_skipped);
            EXPECT_EQ(batch.row_id_start, 2);
            EXPECT_EQ(batch.size, 2);
            EXPECT_EQ(cell1_calls, 3);
            EXPECT_EQ(*fx.pin_requests,
                      (std::vector<std::vector<int64_t>>{{0}}));
        }
        EXPECT_FALSE(cursor->Next(
            2, ColumnInterface::ScanReadMode::DataAndValidity, &batch));
    }
}

TYPED_TEST(ColumnInterfaceTest,
           SingleCellSkipCacheDoesNotReusePriorDecisionAfterFailure) {
    ColumnSpec spec{{2, 2}, {}, /*nullable=*/false, DataType::INT32};
    for (const bool cell0_skipped : {true, false}) {
        SCOPED_TRACE(cell0_skipped);
        auto fx = TypeParam::Create(spec);
        int cell0_calls = 0;
        int cell1_calls = 0;
        auto filter = std::make_shared<const detail::ColumnFilter>(
            detail::ColumnFilter::MetricsSource::PreloadedStatistics,
            [&](int64_t id) {
                if (id == 0) {
                    ++cell0_calls;
                    return cell0_skipped;
                }
                ++cell1_calls;
                if (cell1_calls <= 2) {
                    throw SegcoreError(ErrorCode::FileReadFailed,
                                       "injected filter stats failure");
                }
                return false;
            });

        auto options = ColumnInterface::ScanOptions::ForData(
            0,
            ColumnInterface::TargetType::Int32,
            ColumnInterface::ScanPinPolicy::CursorOwned,
            /*prefetch=*/false);
        options.prefetch_group = 0;
        options.filter = filter;

        auto cursor = fx.column->Scan(nullptr, options);
        ASSERT_NE(cursor, nullptr);
        EXPECT_EQ(cell0_calls, 0);
        EXPECT_EQ(cell1_calls, 0);

        ColumnInterface::ScanBatch batch;
        ASSERT_TRUE(cursor->Next(
            2, ColumnInterface::ScanReadMode::DataAndValidity, &batch));
        EXPECT_EQ(batch.data_skipped, cell0_skipped);
        EXPECT_EQ(batch.row_id_start, 0);
        EXPECT_EQ(batch.size, 2);
        if (!cell0_skipped) {
            EXPECT_EQ(batch.values.data_as<int32_t>()[0], 0);
            EXPECT_EQ(batch.values.data_as<int32_t>()[1], 1);
        }
        EXPECT_EQ(cell0_calls, 1);
        EXPECT_EQ(cell1_calls, 0);
        EXPECT_EQ(cursor->Position(), 2);

        for (int attempt = 1; attempt <= 2; ++attempt) {
            try {
                cursor->Next(
                    2, ColumnInterface::ScanReadMode::DataAndValidity, &batch);
                FAIL() << "demand scan should report FileReadFailed";
            } catch (const SegcoreError& error) {
                EXPECT_EQ(error.get_error_code(), ErrorCode::FileReadFailed);
            }
            EXPECT_EQ(cell1_calls, attempt);
            EXPECT_EQ(cursor->Position(), 2);
        }

        ASSERT_TRUE(cursor->Next(
            2, ColumnInterface::ScanReadMode::DataAndValidity, &batch));
        EXPECT_FALSE(batch.data_skipped);
        EXPECT_EQ(batch.row_id_start, 2);
        EXPECT_EQ(batch.size, 2);
        EXPECT_EQ(batch.values.data_as<int32_t>()[0], 2);
        EXPECT_EQ(batch.values.data_as<int32_t>()[1], 3);
        EXPECT_EQ(cell1_calls, 3);
        EXPECT_FALSE(cursor->Next(
            2, ColumnInterface::ScanReadMode::DataAndValidity, &batch));
        EXPECT_EQ(
            *fx.pin_requests,
            (cell0_skipped ? std::vector<std::vector<int64_t>>{{1}}
                           : std::vector<std::vector<int64_t>>{{0}, {1}}));
    }
}

TYPED_TEST(ColumnInterfaceTest,
           PrefetchRetainsFilterDecisionsAndWarmsNullableSkippedCells) {
    auto make_filter = [](const std::shared_ptr<std::vector<int>>& decisions) {
        return std::make_shared<const detail::ColumnFilter>(
            detail::ColumnFilter::MetricsSource::PreloadedStatistics,
            [decisions](int64_t cell_id) {
                ++(*decisions)[cell_id];
                return cell_id == 0;
            });
    };

    {
        ColumnSpec spec{{2, 2}, {}, /*nullable=*/false};
        spec.data_type = DataType::INT32;
        auto fx = TypeParam::Create(spec);
        auto decisions = std::make_shared<std::vector<int>>(2, 0);
        auto options = ColumnInterface::ScanOptions::ForData(
            0,
            ColumnInterface::TargetType::Int32,
            ColumnInterface::ScanPinPolicy::ResultOwned,
            /*prefetch=*/true);
        options.filter = make_filter(decisions);

        auto cursor = fx.column->Scan(nullptr, options);
        ASSERT_NE(cursor, nullptr);
        EXPECT_EQ(*decisions, (std::vector<int>{1, 1}));
        ASSERT_TRUE(fx.fetched->WaitFor({1}));
        EXPECT_EQ(fx.fetched->Snapshot(), (std::set<cachinglayer::cid_t>{1}));

        ColumnInterface::ScanBatch batch;
        ASSERT_TRUE(cursor->Next(
            4, ColumnInterface::ScanReadMode::DataAndValidity, &batch));
        EXPECT_TRUE(batch.data_skipped);
        ASSERT_TRUE(cursor->Next(
            2, ColumnInterface::ScanReadMode::DataAndValidity, &batch));
        EXPECT_FALSE(batch.data_skipped);
        EXPECT_EQ(*decisions, (std::vector<int>{1, 1}));
    }

    {
        ColumnSpec spec{{2, 2},
                        {{false, true}, {true, true}},
                        /*nullable=*/true};
        spec.data_type = DataType::INT32;
        spec.dense_nullable_payload = true;
        auto fx = TypeParam::Create(spec);
        auto decisions = std::make_shared<std::vector<int>>(2, 0);
        auto options = ColumnInterface::ScanOptions::ForData(
            0,
            ColumnInterface::TargetType::Int32,
            ColumnInterface::ScanPinPolicy::ResultOwned,
            /*prefetch=*/true);
        options.filter = make_filter(decisions);

        auto cursor = fx.column->Scan(nullptr, options);
        ASSERT_NE(cursor, nullptr);
        EXPECT_EQ(*decisions, (std::vector<int>{1, 1}));
        ASSERT_TRUE(fx.fetched->WaitFor({0, 1}));
        EXPECT_EQ(fx.fetched->Snapshot(),
                  (std::set<cachinglayer::cid_t>{0, 1}));

        ColumnInterface::ScanBatch batch;
        ASSERT_TRUE(cursor->Next(
            4, ColumnInterface::ScanReadMode::DataAndValidity, &batch));
        EXPECT_TRUE(batch.data_skipped);
        EXPECT_FALSE(IsScanRowValid(batch, 0));
        EXPECT_TRUE(IsScanRowValid(batch, 1));
        EXPECT_EQ(*decisions, (std::vector<int>{1, 1}));
    }
}

TYPED_TEST(ColumnInterfaceTest, ScanNextClampsLengthToRemainingSegmentRows) {
    ColumnSpec spec{{3, 2}, {}, /*nullable=*/false};
    spec.data_type = DataType::INT32;
    auto fx = TypeParam::Create(spec);

    auto cursor = fx.column->Scan(nullptr,
                                  ColumnInterface::ScanOptions::ForData(
                                      4, ColumnInterface::TargetType::Int32));
    ASSERT_NE(cursor, nullptr);

    ColumnInterface::ScanBatch batch;
    ASSERT_TRUE(cursor->Next(
        1024, ColumnInterface::ScanReadMode::DataAndValidity, &batch));
    EXPECT_EQ(batch.row_id_start, 4);
    EXPECT_EQ(batch.size, 1);
    EXPECT_EQ(batch.values.data_as<int32_t>()[0], 4);
    EXPECT_EQ(cursor->Position(), 5);
    EXPECT_FALSE(cursor->Next(
        1024, ColumnInterface::ScanReadMode::DataAndValidity, &batch));
}

TYPED_TEST(ColumnInterfaceTest, PrefetchOptionSkipsZeroRowCells) {
    ColumnSpec spec{{2, 0, 2},
                    {{true, true}, {}, {true, true}},
                    /*nullable=*/false};
    spec.data_type = DataType::INT32;
    auto fx = TypeParam::Create(spec);

    auto cursor =
        fx.column->Scan(nullptr,
                        ColumnInterface::ScanOptions::ForData(
                            0,
                            ColumnInterface::TargetType::Int32,
                            ColumnInterface::ScanPinPolicy::ResultOwned,
                            /*prefetch=*/true));
    ASSERT_NE(cursor, nullptr);
    // Only non-empty remaining cells are warmed; the zero-row cell is skipped.
    ASSERT_TRUE(fx.fetched->WaitFor({0, 2}));
    EXPECT_EQ(fx.fetched->Snapshot(), (std::set<cachinglayer::cid_t>{0, 2}));
    EXPECT_TRUE(fx.pin_requests->empty());
}

TYPED_TEST(ColumnInterfaceTest, FixedWidthValidityOnlyScanReturnsOnlyValidity) {
    ColumnSpec spec{{4},
                    {{true, false, true, false}},
                    /*nullable=*/true};
    spec.data_type = DataType::INT32;
    auto fx = TypeParam::Create(spec);

    auto cursor = fx.column->Scan(nullptr,
                                  ColumnInterface::ScanOptions::ForData(
                                      0, ColumnInterface::TargetType::None));
    ASSERT_NE(cursor, nullptr);
    EXPECT_TRUE(fx.pin_requests->empty());

    ColumnInterface::ScanBatch batch;
    ASSERT_TRUE(
        cursor->Next(4, ColumnInterface::ScanReadMode::ValidityOnly, &batch));
    EXPECT_EQ(batch.row_id_start, 0);
    EXPECT_EQ(batch.size, 4);
    EXPECT_TRUE(batch.values.empty());
    EXPECT_TRUE(IsScanRowValid(batch, 0));
    EXPECT_FALSE(IsScanRowValid(batch, 1));
    EXPECT_TRUE(IsScanRowValid(batch, 2));
    EXPECT_FALSE(IsScanRowValid(batch, 3));
    EXPECT_EQ(fx.pin_requests->size(), 1u);
    EXPECT_EQ(fx.pin_requests->front(), (std::vector<int64_t>{0}));
}

TYPED_TEST(ColumnInterfaceTest, FixedWidthDataScanPinIsOwnedByResultByDefault) {
    ColumnSpec spec{{5}, {}, /*nullable=*/false};
    spec.data_type = DataType::INT32;
    auto fx = TypeParam::Create(spec);

    auto cursor = fx.column->Scan(nullptr,
                                  ColumnInterface::ScanOptions::ForData(
                                      1, ColumnInterface::TargetType::Int32));
    ASSERT_NE(cursor, nullptr);
    EXPECT_TRUE(fx.pin_requests->empty());

    ColumnInterface::ScanBatch batch;
    ASSERT_TRUE(cursor->Next(
        2, ColumnInterface::ScanReadMode::DataAndValidity, &batch));
    EXPECT_EQ(batch.row_id_start, 1);
    EXPECT_EQ(batch.size, 2);
    EXPECT_NE(batch.owner, nullptr);

    ASSERT_TRUE(cursor->Next(
        1, ColumnInterface::ScanReadMode::DataAndValidity, &batch));
    EXPECT_EQ(batch.row_id_start, 3);
    EXPECT_EQ(batch.size, 1);

    ASSERT_TRUE(cursor->Next(
        1, ColumnInterface::ScanReadMode::DataAndValidity, &batch));
    EXPECT_EQ(batch.row_id_start, 4);
    EXPECT_EQ(batch.size, 1);
    EXPECT_EQ(fx.pin_requests->size(), 3u);
    EXPECT_EQ((*fx.pin_requests)[0], (std::vector<int64_t>{0}));
    EXPECT_EQ((*fx.pin_requests)[1], (std::vector<int64_t>{0}));
    EXPECT_EQ((*fx.pin_requests)[2], (std::vector<int64_t>{0}));
}

TYPED_TEST(ColumnInterfaceTest,
           ResultOwnedScanBatchKeepsPinAfterCursorDestruction) {
    for (const auto mode :
         {ScanReadMode::DataAndValidity, ScanReadMode::ValidityOnly}) {
        ColumnSpec spec{
            {2, 0, 3}, {{true, false}, {}, {true, true, true}}, true};
        spec.data_type = DataType::INT32;
        spec.dense_nullable_payload = true;
        auto fx = TypeParam::Create(spec);
        auto cursor = fx.column->Scan(
            nullptr, ScanOptions::ForData(0, TargetType::Int32));
        ASSERT_NE(cursor, nullptr);
        ScanBatch batch;
        ASSERT_TRUE(cursor->Next(4, mode, &batch));
        EXPECT_EQ(batch.size, 2);
        EXPECT_EQ(cursor->Position(), 2);
        cursor.reset();
        auto evict = [&] {
            if (fx.group) {
                fx.group->ManualEvictCache();
            } else {
                fx.column->ManualEvictCache();
            }
        };
        const int64_t offset[]{0};
        evict();
        EXPECT_TRUE(fx.column->CellsLoaded(offset, 1));
        EXPECT_TRUE(IsScanRowValid(batch, 0));
        EXPECT_FALSE(IsScanRowValid(batch, 1));
        if (mode == ScanReadMode::DataAndValidity) {
            EXPECT_EQ(batch.values.template data_as<int32_t>()[0], 0);
        } else {
            EXPECT_TRUE(batch.values.empty());
        }
        batch = {};
        evict();
        EXPECT_FALSE(fx.column->CellsLoaded(offset, 1));
        EXPECT_EQ(*fx.pin_requests, (std::vector<std::vector<int64_t>>{{0}}));
    }
}

TYPED_TEST(ColumnInterfaceTest, FixedWidthDataScanPinCanBeOwnedByCursor) {
    ColumnSpec spec{{5}, {}, /*nullable=*/false};
    spec.data_type = DataType::INT32;
    auto fx = TypeParam::Create(spec);

    auto cursor =
        fx.column->Scan(nullptr,
                        ColumnInterface::ScanOptions::ForData(
                            0,
                            ColumnInterface::TargetType::Int32,
                            ColumnInterface::ScanPinPolicy::CursorOwned));
    ASSERT_NE(cursor, nullptr);
    EXPECT_TRUE(fx.pin_requests->empty());

    ColumnInterface::ScanBatch batch;
    ASSERT_TRUE(cursor->Next(
        2, ColumnInterface::ScanReadMode::DataAndValidity, &batch));
    EXPECT_EQ(batch.owner, nullptr);
    ASSERT_EQ(fx.pin_requests->size(), 1u);
    EXPECT_EQ(fx.pin_requests->front(), (std::vector<int64_t>{0}));

    ASSERT_TRUE(cursor->Next(
        2, ColumnInterface::ScanReadMode::DataAndValidity, &batch));
    EXPECT_EQ(fx.pin_requests->size(), 1u);

    ASSERT_TRUE(cursor->Next(
        1, ColumnInterface::ScanReadMode::DataAndValidity, &batch));
    EXPECT_EQ(fx.pin_requests->size(), 1u);
}

TYPED_TEST(ColumnInterfaceTest, DataScanPreservesLegacyReaderPinGranularity) {
    ColumnSpec spec{{2, 0, 3}, {{true, false}, {}, {true, true, false}}, true};
    spec.data_type = DataType::INT32;
    spec.dense_nullable_payload = true;
    auto fx = TypeParam::Create(spec);
    constexpr bool all_cells = std::is_same_v<TypeParam, ChunkedColumnFactory>;
    auto cursor = fx.column->Scan(
        nullptr,
        ScanOptions::ForData(
            0,
            TargetType::Int32,
            all_cells ? ScanPinPolicy::AllCells : ScanPinPolicy::CursorOwned));
    ASSERT_NE(cursor, nullptr);
    if constexpr (all_cells) {
        EXPECT_EQ(*fx.pin_requests,
                  (std::vector<std::vector<int64_t>>{{0, 1, 2}}));
        EXPECT_EQ(fx.fetched->Snapshot(),
                  (std::set<cachinglayer::cid_t>{0, 1, 2}));
    } else {
        EXPECT_TRUE(fx.pin_requests->empty());
        EXPECT_TRUE(fx.fetched->Snapshot().empty());
    }

    ScanBatch batch;
    ASSERT_TRUE(cursor->Next(1, ScanReadMode::DataAndValidity, &batch));
    EXPECT_EQ(batch.size, 1);
    EXPECT_EQ(batch.values.template data_as<int32_t>()[0], 0);
    ASSERT_TRUE(cursor->Next(4, ScanReadMode::DataAndValidity, &batch));
    EXPECT_EQ(batch.row_id_start, 1);
    EXPECT_EQ(batch.size, 1);
    EXPECT_FALSE(IsScanRowValid(batch, 0));
    ASSERT_TRUE(cursor->Next(4, ScanReadMode::DataAndValidity, &batch));
    EXPECT_EQ(batch.row_id_start, 2);
    EXPECT_EQ(batch.size, 3);
    EXPECT_EQ(batch.values.template data_as<int32_t>()[0], 2);
    EXPECT_TRUE(IsScanRowValid(batch, 0));
    EXPECT_FALSE(IsScanRowValid(batch, 2));
    const auto evict = [&] {
        if (fx.group) {
            fx.group->ManualEvictCache();
        } else {
            fx.column->ManualEvictCache();
        }
    };
    const int64_t first[]{0};
    const int64_t last[]{2};
    evict();
    EXPECT_EQ(fx.column->CellsLoaded(first, 1), all_cells);
    EXPECT_TRUE(fx.column->CellsLoaded(last, 1));
    if constexpr (all_cells) {
        EXPECT_EQ(fx.pin_requests->size(), 1);
    } else {
        EXPECT_EQ(*fx.pin_requests,
                  (std::vector<std::vector<int64_t>>{{0}, {2}}));
    }
    EXPECT_FALSE(cursor->Next(1, ScanReadMode::DataAndValidity, &batch));
    cursor.reset();
    evict();
    EXPECT_FALSE(fx.column->CellsLoaded(first, 1));
    EXPECT_FALSE(fx.column->CellsLoaded(last, 1));
}

TYPED_TEST(ColumnInterfaceTest,
           AllCellsScanSupportsStartSeekAndFilterWithoutRepinning) {
    ColumnSpec spec{{2, 2}, {{true, false}, {false, true}}, true};
    spec.data_type = DataType::INT32;
    spec.dense_nullable_payload = true;
    auto fx = TypeParam::Create(spec);
    auto options =
        ScanOptions::ForData(1, TargetType::Int32, ScanPinPolicy::AllCells);
    options.filter = std::make_shared<const detail::ColumnFilter>(
        detail::ColumnFilter::MetricsSource::PreloadedStatistics,
        [](int64_t cell_id) { return cell_id == 1; });
    auto cursor = fx.column->Scan(nullptr, options);
    ASSERT_NE(cursor, nullptr);
    EXPECT_EQ(*fx.pin_requests, (std::vector<std::vector<int64_t>>{{0, 1}}));
    EXPECT_EQ(fx.fetched->Snapshot(), (std::set<cachinglayer::cid_t>{0, 1}));
    ScanBatch batch;
    ASSERT_TRUE(cursor->Next(1, ScanReadMode::DataAndValidity, &batch));
    EXPECT_EQ(batch.row_id_start, 1);
    EXPECT_FALSE(IsScanRowValid(batch, 0));
    cursor->Seek(3);
    ASSERT_TRUE(cursor->Next(2, ScanReadMode::DataAndValidity, &batch));
    EXPECT_EQ(batch.row_id_start, 3);
    EXPECT_EQ(batch.size, 1);
    EXPECT_TRUE(batch.data_skipped);
    EXPECT_TRUE(batch.values.empty());
    EXPECT_TRUE(IsScanRowValid(batch, 0));
    EXPECT_FALSE(cursor->Next(1, ScanReadMode::DataAndValidity, &batch));
    const auto evict = [&] {
        if (fx.group) {
            fx.group->ManualEvictCache();
        } else {
            fx.column->ManualEvictCache();
        }
    };
    const int64_t offsets[]{0, 2};
    evict();
    EXPECT_TRUE(fx.column->CellsLoaded(offsets, 2));
    EXPECT_EQ(fx.pin_requests->size(), 1);
    cursor.reset();
    evict();
    EXPECT_FALSE(fx.column->CellsLoaded(offsets, 2));
}

TYPED_TEST(ColumnInterfaceTest,
           CursorOwnedScanReleasesPreviousPinForSkippedCell) {
    ColumnSpec spec{{2, 2}, {}, /*nullable=*/false};
    spec.data_type = DataType::INT32;
    auto fx = TypeParam::Create(spec);
    auto filter = std::make_shared<const detail::ColumnFilter>(
        detail::ColumnFilter::MetricsSource::PreloadedStatistics,
        [](int64_t cell_id) { return cell_id == 1; });
    auto options = ColumnInterface::ScanOptions::ForData(
        0,
        ColumnInterface::TargetType::Int32,
        ColumnInterface::ScanPinPolicy::CursorOwned);
    options.filter = std::move(filter);
    auto cursor = fx.column->Scan(nullptr, options);
    ASSERT_NE(cursor, nullptr);

    ColumnInterface::ScanBatch batch;
    ASSERT_TRUE(cursor->Next(
        2, ColumnInterface::ScanReadMode::DataAndValidity, &batch));
    EXPECT_FALSE(batch.data_skipped);
    const int64_t first_cell_offset[] = {0};
    ASSERT_TRUE(fx.column->CellsLoaded(first_cell_offset, 1));
    const auto evict = [&] {
        if (fx.group != nullptr) {
            fx.group->ManualEvictCache();
        } else {
            fx.column->ManualEvictCache();
        }
    };
    evict();
    EXPECT_TRUE(fx.column->CellsLoaded(first_cell_offset, 1));

    ASSERT_TRUE(cursor->Next(
        2, ColumnInterface::ScanReadMode::DataAndValidity, &batch));
    EXPECT_TRUE(batch.data_skipped);
    evict();
    EXPECT_FALSE(fx.column->CellsLoaded(first_cell_offset, 1));
}

TYPED_TEST(ColumnInterfaceTest, CursorOwnedScanReturnsBeforeCrossingCells) {
    ColumnSpec spec{{3, 4}, {}, /*nullable=*/false};
    spec.data_type = DataType::INT32;
    auto fx = TypeParam::Create(spec);

    auto cursor =
        fx.column->Scan(nullptr,
                        ColumnInterface::ScanOptions::ForData(
                            0,
                            ColumnInterface::TargetType::Int32,
                            ColumnInterface::ScanPinPolicy::CursorOwned));
    ASSERT_NE(cursor, nullptr);

    ColumnInterface::ScanBatch batch;
    ASSERT_TRUE(cursor->Next(
        4, ColumnInterface::ScanReadMode::DataAndValidity, &batch));
    EXPECT_EQ(batch.row_id_start, 0);
    EXPECT_EQ(batch.size, 3);
    ASSERT_EQ(fx.pin_requests->size(), 1u);
    EXPECT_EQ(fx.pin_requests->front(), (std::vector<int64_t>{0}));

    ASSERT_TRUE(cursor->Next(
        3, ColumnInterface::ScanReadMode::DataAndValidity, &batch));
    EXPECT_EQ(batch.row_id_start, 3);
    EXPECT_EQ(batch.size, 3);
    EXPECT_EQ(fx.pin_requests->size(), 2u);
    EXPECT_EQ((*fx.pin_requests)[1], (std::vector<int64_t>{1}));
}

TYPED_TEST(ColumnInterfaceTest, ScanSkipsZeroRowCellsAtBoundaries) {
    ColumnSpec spec{{0, 0, 2, 0, 0, 3, 0, 0}, {}, /*nullable=*/false};
    spec.data_type = DataType::INT32;
    auto fx = TypeParam::Create(spec);

    auto cursor = fx.column->Scan(nullptr,
                                  ColumnInterface::ScanOptions::ForData(
                                      0, ColumnInterface::TargetType::Int32));
    ASSERT_NE(cursor, nullptr);

    ColumnInterface::ScanBatch batch;
    ASSERT_TRUE(cursor->Next(
        5, ColumnInterface::ScanReadMode::DataAndValidity, &batch));
    EXPECT_EQ(batch.row_id_start, 0);
    EXPECT_EQ(batch.size, 2);
    EXPECT_EQ(batch.values.data_as<int32_t>()[0], 0);
    EXPECT_EQ(batch.values.data_as<int32_t>()[1], 1);

    ASSERT_TRUE(cursor->Next(
        3, ColumnInterface::ScanReadMode::DataAndValidity, &batch));
    EXPECT_EQ(batch.row_id_start, 2);
    EXPECT_EQ(batch.size, 3);
    EXPECT_EQ(batch.values.data_as<int32_t>()[0], 2);
    EXPECT_EQ(batch.values.data_as<int32_t>()[2], 4);

    ASSERT_EQ(fx.pin_requests->size(), 2u);
    EXPECT_EQ((*fx.pin_requests)[0], (std::vector<int64_t>{2}));
    EXPECT_EQ((*fx.pin_requests)[1], (std::vector<int64_t>{5}));
}

TYPED_TEST(ColumnInterfaceTest,
           CursorOwnedScanSkipsZeroRowCellsWithoutRepinning) {
    ColumnSpec spec{{0, 0, 2, 0, 0, 3, 0, 0}, {}, /*nullable=*/false};
    spec.data_type = DataType::INT32;
    auto fx = TypeParam::Create(spec);

    auto cursor =
        fx.column->Scan(nullptr,
                        ColumnInterface::ScanOptions::ForData(
                            0,
                            ColumnInterface::TargetType::Int32,
                            ColumnInterface::ScanPinPolicy::CursorOwned));
    ASSERT_NE(cursor, nullptr);

    ColumnInterface::ScanBatch batch;
    ASSERT_TRUE(cursor->Next(
        1, ColumnInterface::ScanReadMode::DataAndValidity, &batch));
    ASSERT_TRUE(cursor->Next(
        1, ColumnInterface::ScanReadMode::DataAndValidity, &batch));
    ASSERT_TRUE(cursor->Next(
        3, ColumnInterface::ScanReadMode::DataAndValidity, &batch));
    EXPECT_EQ(batch.row_id_start, 2);
    EXPECT_EQ(batch.size, 3);
    EXPECT_EQ(batch.values.data_as<int32_t>()[2], 4);

    ASSERT_EQ(fx.pin_requests->size(), 2u);
    EXPECT_EQ((*fx.pin_requests)[0], (std::vector<int64_t>{2}));
    EXPECT_EQ((*fx.pin_requests)[1], (std::vector<int64_t>{5}));
}

TYPED_TEST(ColumnInterfaceTest, SeekSkipsWithoutPinningSkippedCells) {
    ColumnSpec spec{{4, 4}, {}, /*nullable=*/false};
    spec.data_type = DataType::INT32;
    auto fx = TypeParam::Create(spec);

    auto cursor =
        fx.column->Scan(nullptr,
                        ColumnInterface::ScanOptions::ForData(
                            0,
                            ColumnInterface::TargetType::Int32,
                            ColumnInterface::ScanPinPolicy::CursorOwned));
    ASSERT_NE(cursor, nullptr);

    ColumnInterface::ScanBatch batch;
    ASSERT_TRUE(cursor->Next(
        2, ColumnInterface::ScanReadMode::DataAndValidity, &batch));
    ASSERT_EQ(fx.pin_requests->size(), 1u);
    EXPECT_EQ(fx.pin_requests->front(), (std::vector<int64_t>{0}));

    cursor->Seek(5);
    ASSERT_TRUE(cursor->Next(
        1, ColumnInterface::ScanReadMode::DataAndValidity, &batch));
    ASSERT_EQ(fx.pin_requests->size(), 2u);
    EXPECT_EQ((*fx.pin_requests)[1], (std::vector<int64_t>{1}));
}

TYPED_TEST(ColumnInterfaceTest, DataScanRejectsBackwardSeek) {
    ColumnSpec spec{{4}, {}, /*nullable=*/false};
    spec.data_type = DataType::INT32;
    auto fx = TypeParam::Create(spec);

    auto cursor = fx.column->Scan(nullptr,
                                  ColumnInterface::ScanOptions::ForData(
                                      0, ColumnInterface::TargetType::Int32));
    ASSERT_NE(cursor, nullptr);

    ColumnInterface::ScanBatch batch;
    cursor->Seek(1);
    ASSERT_TRUE(cursor->Next(
        2, ColumnInterface::ScanReadMode::DataAndValidity, &batch));
    EXPECT_THROW(cursor->Seek(2), std::exception);
}

TYPED_TEST(ColumnInterfaceTest, NonNullableScanRejectsValidityOnlyMode) {
    ColumnSpec spec{{3, 2}, {}, /*nullable=*/false};
    spec.data_type = DataType::INT32;
    auto fx = TypeParam::Create(spec);

    auto cursor = fx.column->Scan(nullptr,
                                  ColumnInterface::ScanOptions::ForData(
                                      0, ColumnInterface::TargetType::Int32));
    ASSERT_NE(cursor, nullptr);
    EXPECT_TRUE(fx.fetched->Snapshot().empty());
    EXPECT_TRUE(fx.pin_requests->empty());

    ColumnInterface::ScanBatch batch;
    EXPECT_THROW(
        cursor->Next(3, ColumnInterface::ScanReadMode::ValidityOnly, &batch),
        std::exception);
    EXPECT_TRUE(fx.fetched->Snapshot().empty());
    EXPECT_TRUE(fx.pin_requests->empty());
}

TYPED_TEST(ColumnInterfaceTest,
           FixedWidthDataScanReportsAllValidForNonNullableColumn) {
    ColumnSpec spec{{3}, {}, /*nullable=*/false};
    spec.data_type = DataType::INT32;
    auto fx = TypeParam::Create(spec);

    auto cursor = fx.column->Scan(nullptr,
                                  ColumnInterface::ScanOptions::ForData(
                                      0, ColumnInterface::TargetType::Int32));
    ASSERT_NE(cursor, nullptr);

    ColumnInterface::ScanBatch batch;
    ASSERT_TRUE(cursor->Next(
        3, ColumnInterface::ScanReadMode::DataAndValidity, &batch));
    EXPECT_FALSE(batch.validity);
    for (int64_t i = 0; i < batch.size; ++i) {
        EXPECT_TRUE(IsScanRowValid(batch, i));
    }
}

TYPED_TEST(ColumnInterfaceTest,
           FixedWidthTakePreservesOrderDuplicatesAcrossChunks) {
    ColumnSpec spec{{3, 2}, {}, /*nullable=*/false};
    spec.data_type = DataType::INT32;
    auto fx = TypeParam::Create(spec);

    const FixedVector<int32_t> offsets{2, 0, 0, 4, 3, 1};
    auto take = fx.column->Take(
        nullptr,
        ColumnInterface::TakeOptions{
            ColumnInterface::OffsetView::From(
                offsets.data(), static_cast<int64_t>(offsets.size())),
            ColumnInterface::TargetType::Int32});
    ASSERT_NE(take, nullptr);
    ASSERT_EQ(take->Size(), static_cast<int64_t>(offsets.size()));
    EXPECT_TRUE(fx.pin_requests->empty());

    std::vector<int32_t> actual;
    for (int64_t i = 0; i < take->Size(); ++i) {
        const auto item = take->template Get<int32_t>(i);
        ASSERT_TRUE(item.value.has_value());
        actual.emplace_back(*item.value);
        EXPECT_TRUE(item.is_valid);
        EXPECT_FALSE(item.data_skipped);
    }

    EXPECT_EQ(actual, (std::vector<int32_t>{2, 0, 0, 4, 3, 1}));
    ASSERT_EQ(fx.pin_requests->size(), 3u);
    EXPECT_EQ((*fx.pin_requests)[0], (std::vector<int64_t>{0}));
    EXPECT_EQ((*fx.pin_requests)[1], (std::vector<int64_t>{1}));
    EXPECT_EQ((*fx.pin_requests)[2], (std::vector<int64_t>{0}));
}

TYPED_TEST(ColumnInterfaceTest, TakeCandidateMaskExcludesCellsBeforePin) {
    for (const auto nullable : {false, true}) {
        for (const auto policy :
             {TakePinPolicy::CurrentCell, TakePinPolicy::Batch}) {
            ColumnSpec spec{{2, 2, 2},
                            {{true, false}, {true, true}, {true, false}},
                            nullable};
            spec.data_type = DataType::INT32;
            spec.dense_nullable_payload = true;
            auto fx = TypeParam::Create(spec);
            const int64_t offsets[]{4, -1, 0, 5, 4, 2};
            TargetBitmap backing(6 + 13, false);
            auto candidates = backing.view(7, 6);
            const auto candidate_view = candidates.view();
            for (const auto i : {0, 2, 3, 4}) {
                candidates.set(i);
            }
            auto take = fx.column->Take(nullptr,
                                        {OffsetView::From(offsets, 6),
                                         TargetType::Int32,
                                         nullptr,
                                         policy,
                                         &candidate_view});
            ASSERT_NE(take, nullptr);
            EXPECT_EQ(take->Size(), 6);
            EXPECT_THROW(take->template Get<int32_t>(1), SegcoreError);
            EXPECT_THROW(take->IsValid(5), SegcoreError);
            for (const auto i : {0, 2, 3, 4}) {
                const auto item = take->template Get<int32_t>(i);
                EXPECT_EQ(item.is_valid, !nullable || offsets[i] != 5);
                if (item.is_valid) {
                    ASSERT_TRUE(item.value);
                    EXPECT_EQ(*item.value, offsets[i]);
                }
            }
            const auto owned = take->GetOwn();
            EXPECT_EQ(owned.size, 6);
            EXPECT_EQ(owned.values.template data_as<int32_t>()[0], 4);
            EXPECT_EQ(owned.values.template data_as<int32_t>()[2], 0);
            EXPECT_EQ(owned.values.template data_as<int32_t>()[4], 4);
            EXPECT_EQ(fx.fetched->Snapshot().count(1), 0);
            EXPECT_EQ(offsets[1], -1);
            EXPECT_FALSE(candidates[1]);
        }
    }
}

TYPED_TEST(ColumnInterfaceTest, GroupedTakeLooksPastLongRunsAndMaskedGaps) {
    ColumnSpec spec{{2, 2, 2},
                    {{true, false}, {true, true}, {true, false}},
                    /*nullable=*/true,
                    DataType::INT32,
                    /*dense_nullable_payload=*/true};
    for (const bool masked : {false, true}) {
        auto fx = TypeParam::Create(spec);
        std::vector<int64_t> offsets(600, 0);
        offsets[1] = 1;
        if (masked) {
            offsets.insert(offsets.end(), 300, -1);
        }
        const int64_t next = offsets.size();
        offsets.insert(offsets.end(), {5, 4, 0, 1});
        TargetBitmap candidates(offsets.size(), true);
        for (int64_t i = 600; i < next; ++i) {
            candidates[i] = false;
        }
        const auto mask = candidates.view();
        auto take =
            fx.column->Take(nullptr,
                            {OffsetView::From(offsets.data(), offsets.size()),
                             TargetType::Int32,
                             nullptr,
                             TakePinPolicy::CurrentCell,
                             masked ? &mask : nullptr,
                             42});
        ASSERT_NE(take, nullptr);
        for (int64_t i = 0; i < take->Size(); ++i) {
            if (!candidates[i]) {
                continue;
            }
            if (i == next) {
                ASSERT_TRUE(fx.fetched->WaitFor({0, 2}));
                EXPECT_EQ(*fx.pin_requests,
                          (std::vector<std::vector<int64_t>>{{0}}));
            }
            const auto item = take->template Get<int32_t>(i);
            ASSERT_EQ(item.is_valid, offsets[i] % 2 == 0);
            ASSERT_EQ(item.value.has_value(), item.is_valid);
            if (item.is_valid) {
                EXPECT_EQ(*item.value, offsets[i]);
            }
        }
        EXPECT_EQ(*fx.pin_requests,
                  (std::vector<std::vector<int64_t>>{{0}, {2}, {0}}));
        EXPECT_EQ(fx.fetched->Snapshot(),
                  (std::set<cachinglayer::cid_t>{0, 2}));
    }
}

TYPED_TEST(ColumnInterfaceTest, GroupedTakeRewindsWithinTheBorrowedCell) {
    ColumnSpec spec{{2, 2},
                    {{true, false}, {true, true}},
                    /*nullable=*/true,
                    DataType::INT32,
                    /*dense_nullable_payload=*/true};
    auto fx = TypeParam::Create(spec);
    const int32_t offsets[]{0, -1, 3, 1};
    TargetBitmap candidates(4, true);
    candidates[1] = false;
    const auto mask = candidates.view();
    auto take = fx.column->Take(nullptr,
                                {OffsetView::From(offsets, 4),
                                 TargetType::Int32,
                                 nullptr,
                                 TakePinPolicy::CurrentCell,
                                 &mask,
                                 42});
    ASSERT_NE(take, nullptr);
    // The last row needs no lookahead. Rewinding to the first row reuses
    // the same pin but now has a different successor, past a masked offset.
    EXPECT_FALSE(take->template Get<int32_t>(3).is_valid);
    EXPECT_EQ(fx.fetched->Snapshot(), (std::set<cachinglayer::cid_t>{0}));
    EXPECT_EQ(take->template Get<int32_t>(0).value, 0);
    EXPECT_TRUE(fx.fetched->WaitFor({0, 1}));
    EXPECT_EQ(*fx.pin_requests, (std::vector<std::vector<int64_t>>{{0}}));
    EXPECT_EQ(take->template Get<int32_t>(2).value, 3);
    EXPECT_EQ(take->template Get<int32_t>(0).value, 0);
    EXPECT_EQ(*fx.pin_requests,
              (std::vector<std::vector<int64_t>>{{0}, {1}, {0}}));
    const auto own = take->GetOwn();
    ASSERT_EQ(own.size, 4);
    EXPECT_EQ(own.values.template data_as<int32_t>()[0], 0);
    EXPECT_EQ(own.values.template data_as<int32_t>()[2], 3);
    ASSERT_TRUE(own.validity);
    EXPECT_FALSE(own.validity[3]);
}

TYPED_TEST(ColumnInterfaceTest, GroupedTakeNeverCachesAFailedFilterDecision) {
    ColumnSpec spec{{1, 1}, {}, /*nullable=*/false, DataType::INT32};
    auto fx = TypeParam::Create(spec);
    const int64_t offsets[]{0, 1};
    int attempts = 0;
    auto filter = std::make_shared<const detail::ColumnFilter>(
        detail::ColumnFilter::MetricsSource::PreloadedStatistics,
        [&](int64_t id) {
            if (id == 0) {
                return false;
            }
            if (++attempts <= 2) {
                throw SegcoreError(ErrorCode::FileReadFailed, "test filter");
            }
            return true;
        });
    auto take = fx.column->Take(nullptr,
                                {OffsetView::From(offsets, 2),
                                 TargetType::Int32,
                                 filter,
                                 TakePinPolicy::CurrentCell,
                                 nullptr,
                                 42});
    ASSERT_NE(take, nullptr);
    EXPECT_EQ(take->template Get<int32_t>(0).value, 0);
    EXPECT_EQ(attempts, 1);
    try {
        take->template Get<int32_t>(1);
        FAIL() << "demand should report the filter error";
    } catch (const SegcoreError& error) {
        EXPECT_EQ(error.get_error_code(), ErrorCode::FileReadFailed);
    }
    EXPECT_TRUE(take->template Get<int32_t>(1).data_skipped);
    EXPECT_TRUE(take->template Get<int32_t>(1).data_skipped);
    EXPECT_EQ(attempts, 3);
    EXPECT_EQ(*fx.pin_requests, (std::vector<std::vector<int64_t>>{{0}}));
}

TYPED_TEST(ColumnInterfaceTest, GroupedTakeResumesAfterExactly256Positions) {
    ColumnSpec spec{{1, 1}, {}, /*nullable=*/false, DataType::INT32};
    auto fx = TypeParam::Create(spec);
    std::vector<int64_t> offsets(257, 0);
    offsets.push_back(1);
    std::vector<int64_t> decisions;
    auto filter = std::make_shared<const detail::ColumnFilter>(
        detail::ColumnFilter::MetricsSource::PreloadedStatistics,
        [&](int64_t id) {
            decisions.push_back(id);
            return false;
        });
    auto take =
        fx.column->Take(nullptr,
                        {OffsetView::From(offsets.data(), offsets.size()),
                         TargetType::Int32,
                         filter,
                         TakePinPolicy::CurrentCell,
                         nullptr,
                         42});
    ASSERT_NE(take, nullptr);
    // Filter decisions are synchronous. The next cell at position 257
    // must be outside the first planning pass, even with a large byte budget.
    EXPECT_EQ(take->template Get<int32_t>(0).value, 0);
    EXPECT_EQ(take->template Get<int32_t>(255).value, 0);
    EXPECT_EQ(decisions, (std::vector<int64_t>{0}));
    EXPECT_EQ(take->template Get<int32_t>(256).value, 0);
    EXPECT_EQ(decisions, (std::vector<int64_t>{0, 1}));
    EXPECT_TRUE(fx.fetched->WaitFor({0, 1}));
    EXPECT_EQ(*fx.pin_requests, (std::vector<std::vector<int64_t>>{{0}}));
}

TYPED_TEST(ColumnInterfaceTest, GroupedTakeValidityBypassesTheDataFilter) {
    ColumnSpec spec{{1, 1},
                    {{false}, {true}},
                    /*nullable=*/true,
                    DataType::INT32,
                    /*dense_nullable_payload=*/true};
    auto fx = TypeParam::Create(spec);
    const int64_t offsets[]{0, 1};
    int decisions = 0;
    auto filter = std::make_shared<const detail::ColumnFilter>(
        detail::ColumnFilter::MetricsSource::PreloadedStatistics,
        [&](int64_t) {
            ++decisions;
            return true;
        },
        /*skipped_validity_required=*/false);
    auto take = fx.column->Take(nullptr,
                                {OffsetView::From(offsets, 2),
                                 TargetType::Int32,
                                 filter,
                                 TakePinPolicy::CurrentCell,
                                 nullptr,
                                 42});
    ASSERT_NE(take, nullptr);
    EXPECT_FALSE(take->IsValid(0));
    EXPECT_TRUE(take->IsValid(1));
    EXPECT_EQ(decisions, 0);
    EXPECT_TRUE(take->template Get<int32_t>(1).data_skipped);
    EXPECT_EQ(decisions, 1);
}

TYPED_TEST(ColumnInterfaceTest, TakeEmptyCandidateMaskNeverPlansOrPins) {
    for (const auto policy :
         {TakePinPolicy::CurrentCell, TakePinPolicy::Batch}) {
        ColumnSpec spec{{2, 2}, {}, true};
        spec.data_type = DataType::INT32;
        auto fx = TypeParam::Create(spec);
        const int32_t offsets[]{-1, 100};
        TargetBitmap candidates(2, false);
        const auto candidate_view = candidates.view();
        auto filter = std::make_shared<const detail::ColumnFilter>(
            detail::ColumnFilter::MetricsSource::PreloadedStatistics,
            [](int64_t) {
                ADD_FAILURE() << "excluded offsets must not reach the filter";
                return false;
            });
        auto options = TakeOptions{OffsetView::From(offsets, 2),
                                   TargetType::Int32,
                                   filter,
                                   policy,
                                   &candidate_view};
        auto take = fx.column->Take(nullptr, options);
        ASSERT_NE(take, nullptr);
        EXPECT_EQ(take->GetOwn().size, 2);
        EXPECT_TRUE(fx.pin_requests->empty());
        TargetBitmap wrong_size(1, true);
        const auto wrong_size_view = wrong_size.view();
        options.candidate_mask = &wrong_size_view;
        EXPECT_THROW(fx.column->Take(nullptr, options), SegcoreError);
        EXPECT_TRUE(fx.pin_requests->empty());
    }
}

TYPED_TEST(ColumnInterfaceTest, TakeCandidateMaskKeepsNullableFilterValidity) {
    for (const auto nullable : {false, true}) {
        for (const auto policy :
             {TakePinPolicy::CurrentCell, TakePinPolicy::Batch}) {
            ColumnSpec spec{{2, 2, 2},
                            {{true, false}, {true, true}, {true, false}},
                            nullable};
            spec.data_type = DataType::INT32;
            spec.dense_nullable_payload = true;
            auto fx = TypeParam::Create(spec);
            const int32_t offsets[]{1, -1, 4, 2};
            TargetBitmap candidates(4, false);
            const auto candidate_view = candidates.view();
            candidates.set(0);
            candidates.set(2);
            auto filter = std::make_shared<const detail::ColumnFilter>(
                detail::ColumnFilter::MetricsSource::PreloadedStatistics,
                [](int64_t cell) {
                    EXPECT_NE(cell, 1);
                    return cell == 0;
                });
            auto take = fx.column->Take(nullptr,
                                        {OffsetView::From(offsets, 4),
                                         TargetType::Int32,
                                         filter,
                                         policy,
                                         &candidate_view});
            ASSERT_NE(take, nullptr);
            const auto skipped = take->template Get<int32_t>(0);
            EXPECT_TRUE(skipped.data_skipped);
            EXPECT_EQ(skipped.is_valid, !nullable);
            EXPECT_FALSE(skipped.value);
            EXPECT_EQ(*take->template Get<int32_t>(2).value, 4);
            EXPECT_EQ(fx.fetched->Snapshot().count(0), nullable ? 1 : 0);
            EXPECT_EQ(fx.fetched->Snapshot().count(1), 0);
        }
    }
}

TYPED_TEST(ColumnInterfaceTest,
           TakeKeepsSkippedRowsAlignedWithoutPinningNonNullableData) {
    ColumnSpec spec{{2, 2}, {}, /*nullable=*/false};
    spec.data_type = DataType::INT32;
    auto fx = TypeParam::Create(spec);
    auto filter = std::make_shared<const detail::ColumnFilter>(
        detail::ColumnFilter::MetricsSource::PreloadedStatistics,
        [](int64_t cell_id) { return cell_id == 0; });

    const FixedVector<int32_t> offsets{0, 3, 1};
    auto take = fx.column->Take(
        nullptr,
        ColumnInterface::TakeOptions{
            ColumnInterface::OffsetView::From(
                offsets.data(), static_cast<int64_t>(offsets.size())),
            ColumnInterface::TargetType::Int32,
            std::move(filter)});
    ASSERT_NE(take, nullptr);

    const auto skipped_first = take->template Get<int32_t>(0);
    EXPECT_TRUE(skipped_first.is_valid);
    EXPECT_TRUE(skipped_first.data_skipped);
    EXPECT_FALSE(skipped_first.value.has_value());
    EXPECT_TRUE(fx.pin_requests->empty());

    const auto active = take->template Get<int32_t>(1);
    ASSERT_TRUE(active.value.has_value());
    EXPECT_EQ(*active.value, 3);
    EXPECT_FALSE(active.data_skipped);

    const auto skipped_last = take->template Get<int32_t>(2);
    EXPECT_TRUE(skipped_last.data_skipped);
    EXPECT_FALSE(skipped_last.value.has_value());
    ASSERT_EQ(fx.pin_requests->size(), 1u);
    EXPECT_EQ((*fx.pin_requests)[0], (std::vector<int64_t>{1}));

    const auto owned = take->GetOwn();
    ASSERT_TRUE(owned.data_skipped);
    EXPECT_TRUE(owned.data_skipped[0]);
    EXPECT_FALSE(owned.data_skipped[1]);
    EXPECT_TRUE(owned.data_skipped[2]);
    // Materializing the aligned result still must not pin the skipped Cell.
    ASSERT_EQ(fx.pin_requests->size(), 1u);
}

TYPED_TEST(ColumnInterfaceTest,
           NullableSkipMayOmitValidityOnlyForNullRejectingConsumer) {
    for (const bool needs_validity : {false, true}) {
        for (const bool prefetch : {false, true}) {
            ColumnSpec spec{{2, 2}, {{false, true}, {true, true}}, true};
            spec.data_type = DataType::INT32;
            auto fx = TypeParam::Create(spec);
            auto filter = std::make_shared<const detail::ColumnFilter>(
                detail::ColumnFilter::MetricsSource::PreloadedStatistics,
                [](int64_t) { return true; },
                needs_validity);
            auto options = ColumnInterface::ScanOptions::ForData(
                0,
                ColumnInterface::TargetType::Int32,
                ColumnInterface::ScanPinPolicy::CursorOwned,
                prefetch);
            options.filter = filter;
            auto cursor = fx.column->Scan(nullptr, options);
            ASSERT_NE(cursor, nullptr);
            ColumnInterface::ScanBatch batch;
            ASSERT_TRUE(cursor->Next(
                4, ColumnInterface::ScanReadMode::DataAndValidity, &batch));
            EXPECT_TRUE(batch.data_skipped);
            EXPECT_TRUE(batch.values.empty());
            if (needs_validity) {
                ASSERT_TRUE(batch.validity);
                EXPECT_FALSE(batch.validity[0]);
                EXPECT_TRUE(batch.validity[1]);
                EXPECT_FALSE(fx.pin_requests->empty());
            } else {
                EXPECT_FALSE(batch.validity);
                EXPECT_TRUE(fx.pin_requests->empty());
            }

            const int32_t offsets[] = {0, 1, 0};
            auto take = fx.column->Take(
                nullptr,
                ColumnInterface::TakeOptions{
                    ColumnInterface::OffsetView::From(offsets, 3),
                    ColumnInterface::TargetType::Int32,
                    filter});
            ASSERT_NE(take, nullptr);
            for (int64_t i = 0; i < 3; ++i) {
                const auto item = take->template Get<int32_t>(i);
                EXPECT_TRUE(item.data_skipped);
                EXPECT_FALSE(item.value.has_value());
                EXPECT_EQ(item.is_valid, !needs_validity || offsets[i] == 1);
            }
            if (!needs_validity) {
                EXPECT_TRUE(fx.pin_requests->empty());
            }
        }
    }
}

TYPED_TEST(ColumnInterfaceTest, TakeSkippedNullableRowsStillReadRealValidity) {
    ColumnSpec spec{{2, 2}, {{false, true}, {true, true}}, /*nullable=*/true};
    spec.data_type = DataType::INT32;
    auto fx = TypeParam::Create(spec);
    auto filter = std::make_shared<const detail::ColumnFilter>(
        detail::ColumnFilter::MetricsSource::PreloadedStatistics,
        [](int64_t cell_id) { return cell_id == 0; });

    const FixedVector<int32_t> offsets{0, 1, 3};
    auto take = fx.column->Take(
        nullptr,
        ColumnInterface::TakeOptions{
            ColumnInterface::OffsetView::From(
                offsets.data(), static_cast<int64_t>(offsets.size())),
            ColumnInterface::TargetType::Int32,
            std::move(filter)});
    ASSERT_NE(take, nullptr);

    const auto null_skipped = take->template Get<int32_t>(0);
    EXPECT_FALSE(null_skipped.is_valid);
    EXPECT_TRUE(null_skipped.data_skipped);
    EXPECT_FALSE(null_skipped.value.has_value());

    const auto valid_skipped = take->template Get<int32_t>(1);
    EXPECT_TRUE(valid_skipped.is_valid);
    EXPECT_TRUE(valid_skipped.data_skipped);
    EXPECT_FALSE(valid_skipped.value.has_value());

    const auto active = take->template Get<int32_t>(2);
    EXPECT_TRUE(active.is_valid);
    EXPECT_FALSE(active.data_skipped);
    ASSERT_TRUE(active.value.has_value());
    EXPECT_EQ(*active.value, 3);
    ASSERT_EQ(fx.pin_requests->size(), 2u);
    EXPECT_EQ((*fx.pin_requests)[0], (std::vector<int64_t>{0}));
    EXPECT_EQ((*fx.pin_requests)[1], (std::vector<int64_t>{1}));
}

TYPED_TEST(ColumnInterfaceTest, SparseWindowUsesOnlyCandidateOffsets) {
    ColumnSpec spec{{1, 1, 1, 1, 1, 1}, {}, false};
    spec.data_type = DataType::INT32;
    auto fx = TypeParam::Create(spec);
    const int64_t offsets[]{5, 1, 3, 5};
    TargetBitmap mask(4, true);
    mask[2] = false;
    TargetBitmapView selected(mask);
    auto take = fx.column->Take(nullptr,
                                {OffsetView::From(offsets, 4),
                                 TargetType::Int32,
                                 nullptr,
                                 TakePinPolicy::CurrentCell,
                                 &selected,
                                 123});
    ASSERT_NE(take, nullptr);
    auto items = take->template Access<int32_t>();
    for (auto position : {0, 1, 3}) {
        EXPECT_EQ(items[position].value, offsets[position]);
    }
    take.reset();
    EXPECT_EQ(fx.fetched->Snapshot(), (std::set<cachinglayer::cid_t>{1, 5}));
}

TYPED_TEST(ColumnInterfaceTest, TakeAccessorPreservesStateAfterGetOwn) {
    for (const auto policy :
         {TakePinPolicy::CurrentCell, TakePinPolicy::Batch}) {
        ColumnSpec spec{{2, 2}, {{false, true}, {true, false}}, true};
        spec.data_type = DataType::INT32;
        spec.dense_nullable_payload = true;
        auto fx = TypeParam::Create(spec);
        auto filter_calls = std::make_shared<int>(0);
        auto filter = std::make_shared<const detail::ColumnFilter>(
            detail::ColumnFilter::MetricsSource::PreloadedStatistics,
            [filter_calls](int64_t cell_id) {
                ++*filter_calls;
                return cell_id == 0;
            });
        const int64_t offsets[]{0, 1, 2, 3};
        auto take = fx.column->Take(
            nullptr,
            {OffsetView::From(offsets, 4), TargetType::Int32, filter, policy});
        ASSERT_NE(take, nullptr);
        const auto items = take->template Access<int32_t>();
        const auto check = [&] {
            for (int64_t i = 0; i < 4; ++i) {
                const auto item = items[i];
                EXPECT_EQ(item.is_valid, i == 1 || i == 2);
                EXPECT_EQ(item.data_skipped, i < 2);
                EXPECT_EQ(item.value.has_value(), i == 2);
                if (item.value) {
                    EXPECT_EQ(*item.value, 2);
                }
            }
        };
        const auto check_validity = [&] {
            const auto before = *filter_calls;
            for (int64_t i = 0; i < 4; ++i) {
                EXPECT_EQ(take->IsValid(i), i == 1 || i == 2);
            }
            EXPECT_EQ(*filter_calls, before);
        };
        check_validity();
        check();
        const auto owned = take->GetOwn();
        ASSERT_TRUE(owned.validity);
        ASSERT_TRUE(owned.data_skipped);
        check_validity();
        check();
    }
}

TYPED_TEST(ColumnInterfaceTest,
           ScanReturnsExplicitSkippedBatchWithoutExposingCellPlan) {
    ColumnSpec spec{{2, 2}, {}, /*nullable=*/false};
    spec.data_type = DataType::INT32;
    auto fx = TypeParam::Create(spec);
    auto options = ColumnInterface::ScanOptions::ForData(
        0, ColumnInterface::TargetType::Int32);
    options.filter = std::make_shared<const detail::ColumnFilter>(
        detail::ColumnFilter::MetricsSource::PreloadedStatistics,
        [](int64_t cell_id) { return cell_id == 0; });
    auto cursor = fx.column->Scan(nullptr, options);
    ASSERT_NE(cursor, nullptr);

    ColumnInterface::ScanBatch skipped;
    ASSERT_TRUE(cursor->Next(
        4, ColumnInterface::ScanReadMode::DataAndValidity, &skipped));
    EXPECT_EQ(skipped.row_id_start, 0);
    EXPECT_EQ(skipped.size, 2);
    EXPECT_TRUE(skipped.data_skipped);
    EXPECT_TRUE(skipped.values.empty());
    EXPECT_TRUE(fx.pin_requests->empty());

    ColumnInterface::ScanBatch active;
    ASSERT_TRUE(cursor->Next(
        2, ColumnInterface::ScanReadMode::DataAndValidity, &active));
    EXPECT_EQ(active.row_id_start, 2);
    EXPECT_EQ(active.size, 2);
    EXPECT_FALSE(active.data_skipped);
    EXPECT_EQ(active.values.data_as<int32_t>()[0], 2);
    ASSERT_EQ(fx.pin_requests->size(), 1u);
    EXPECT_EQ((*fx.pin_requests)[0], (std::vector<int64_t>{1}));
}

TYPED_TEST(ColumnInterfaceTest, TakePreservesRequestedOrderWithoutEagerPin) {
    ColumnSpec spec{{3, 2}, {}, /*nullable=*/false};
    spec.data_type = DataType::INT32;
    auto fx = TypeParam::Create(spec);

    const FixedVector<int32_t> offsets{4, 1, 3, 1};
    EXPECT_TRUE(fx.pin_requests->empty());

    auto take = fx.column->Take(
        nullptr,
        ColumnInterface::TakeOptions{
            ColumnInterface::OffsetView::From(
                offsets.data(), static_cast<int64_t>(offsets.size())),
            ColumnInterface::TargetType::Int32});
    ASSERT_NE(take, nullptr);
    ASSERT_EQ(take->Size(), static_cast<int64_t>(offsets.size()));
    EXPECT_TRUE(fx.pin_requests->empty());

    const auto items = take->template Access<int32_t>();
    ASSERT_EQ(items.Size(), static_cast<int64_t>(offsets.size()));
    std::vector<int32_t> actual;
    for (int64_t i = 0; i < items.Size(); ++i) {
        actual.emplace_back(*items[i].value);
    }
    EXPECT_EQ(actual, (std::vector<int32_t>{4, 1, 3, 1}));
}

TYPED_TEST(ColumnInterfaceTest,
           BatchTakePinsOnlyRequestedCellsUntilResultDestruction) {
    ColumnSpec spec{
        {2, 2, 2}, {{true, false}, {true, true}, {false, true}}, true};
    spec.data_type = DataType::INT32;
    spec.dense_nullable_payload = true;
    auto fx = TypeParam::Create(spec);
    const int64_t offsets[]{5, 1, 4, 0, 5};
    auto take = fx.column->Take(nullptr,
                                {OffsetView::From(offsets, std::size(offsets)),
                                 TargetType::Int32,
                                 nullptr,
                                 TakePinPolicy::Batch});
    ASSERT_NE(take, nullptr);
    EXPECT_EQ(*fx.pin_requests, (std::vector<std::vector<int64_t>>{{2, 0}}));
    EXPECT_EQ(fx.fetched->Snapshot(), (std::set<cachinglayer::cid_t>{0, 2}));
    EXPECT_EQ(*fx.cell_reads, (std::vector<int64_t>{2, 0}));
    const auto items = take->template Access<int32_t>();
    for (const auto i : {3, 0, 2, 1, 4, 0, 3}) {
        const bool valid = offsets[i] != 1 && offsets[i] != 4;
        const auto item = items[i];
        EXPECT_EQ(item.is_valid, valid);
        EXPECT_EQ(item.value.has_value(), valid);
        EXPECT_FALSE(item.data_skipped);
        EXPECT_EQ(take->IsValid(i), valid);
        if (valid) {
            ASSERT_TRUE(item.value.has_value());
            EXPECT_EQ(*item.value, offsets[i]);
        }
    }
    EXPECT_EQ(fx.pin_requests->size(), 1u);
    auto evict = [&] {
        if (fx.group) {
            fx.group->ManualEvictCache();
        } else {
            fx.column->ManualEvictCache();
        }
    };
    for (int repeat = 0; repeat < 32; ++repeat) {
        evict();
        for (const auto i : {0, 3, 4, 3}) {
            const auto item = items[i];
            ASSERT_TRUE(item.is_valid);
            ASSERT_TRUE(item.value.has_value());
            EXPECT_EQ(*item.value, offsets[i]);
        }
    }
    EXPECT_EQ(fx.pin_requests->size(), 1u);
    EXPECT_EQ(*fx.cell_reads, (std::vector<int64_t>{2, 0}));
    evict();
    EXPECT_TRUE(fx.column->CellsLoaded(offsets, std::size(offsets)));
    EXPECT_EQ(*items[3].value, 0);
    const auto owned = take->GetOwn();
    evict();
    EXPECT_TRUE(fx.column->CellsLoaded(offsets, std::size(offsets)));
    EXPECT_EQ(fx.pin_requests->size(), 1u);
    const auto reads = fx.cell_reads->size();
    EXPECT_EQ(*items[0].value, 5);
    EXPECT_EQ(fx.cell_reads->size(), reads);
    take.reset();
    evict();
    EXPECT_FALSE(fx.column->CellsLoaded(offsets, std::size(offsets)));
    EXPECT_EQ(owned.values.template data_as<int32_t>()[0], 5);
    EXPECT_FALSE(owned.validity[1]);
    EXPECT_FALSE(owned.validity[2]);
}

TYPED_TEST(ColumnInterfaceTest,
           BatchTakeSingleCellReadsOnceAndKeepsPinAcrossGetOwn) {
    for (const bool nullable : {false, true}) {
        ColumnSpec spec{{2, 3, 2},
                        {{true, true}, {true, false, true}, {true, true}},
                        nullable};
        spec.data_type = DataType::INT32;
        spec.dense_nullable_payload = true;
        auto fx = TypeParam::Create(spec);
        const int64_t offsets[]{4, 2, 3, 4, 2};
        auto take =
            fx.column->Take(nullptr,
                            {OffsetView::From(offsets, std::size(offsets)),
                             TargetType::Int32,
                             nullptr,
                             TakePinPolicy::Batch});
        ASSERT_NE(take, nullptr);
        const std::vector<std::vector<int64_t>> expected_pins{{1}};
        EXPECT_EQ(*fx.pin_requests, expected_pins);
        EXPECT_EQ(*fx.cell_reads, (std::vector<int64_t>{1}));
        const auto items = take->template Access<int32_t>();
        for (const auto i : {0, 2, 4, 1, 3, 0}) {
            const auto item = items[i];
            const auto valid = !nullable || offsets[i] != 3;
            EXPECT_EQ(item.is_valid, valid);
            EXPECT_EQ(item.value.has_value(), valid);
            EXPECT_EQ(take->IsValid(i), valid);
            if (valid) {
                ASSERT_TRUE(item.value.has_value());
                EXPECT_EQ(*item.value, offsets[i]);
            }
        }
        const auto owned = take->GetOwn();
        auto evict = [&] {
            if (fx.group) {
                fx.group->ManualEvictCache();
            } else {
                fx.column->ManualEvictCache();
            }
        };
        evict();
        EXPECT_TRUE(fx.column->CellsLoaded(offsets, std::size(offsets)));
        EXPECT_EQ(*fx.cell_reads, (std::vector<int64_t>{1}));
        const auto reads = fx.cell_reads->size();
        EXPECT_EQ(*items[0].value, 4);
        EXPECT_EQ(fx.cell_reads->size(), reads);
        take.reset();
        evict();
        EXPECT_FALSE(fx.column->CellsLoaded(offsets, std::size(offsets)));
        EXPECT_EQ(owned.values.template data_as<int32_t>()[0], 4);
        EXPECT_EQ(*fx.pin_requests, expected_pins);
    }
}

TYPED_TEST(ColumnInterfaceTest,
           BatchTakeLocationsStayAlignedWithInputPositions) {
    const auto check = [&]<typename Offset>(bool nullable, bool masked) {
        ColumnSpec spec{{3, 1, 4, 2, 3},
                        {{true, false, true},
                         {false},
                         {true, false, true, true},
                         {false, true},
                         {true, false, true}},
                        nullable};
        spec.data_type = DataType::INT32;
        spec.dense_nullable_payload = true;
        auto fx = TypeParam::Create(spec);
        const Offset offsets[]{12, 0, 5, 3, 12, 8, 2, masked ? -1 : 1, 5, 10};
        TargetBitmap candidates(std::size(offsets), true);
        const auto candidate_view = candidates.view();
        candidates.set(7, !masked);
        auto filter = std::make_shared<const detail::ColumnFilter>(
            detail::ColumnFilter::MetricsSource::PreloadedStatistics,
            [](int64_t cell_id) { return cell_id == 2; });
        auto take =
            fx.column->Take(nullptr,
                            {OffsetView::From(offsets, std::size(offsets)),
                             TargetType::Int32,
                             filter,
                             TakePinPolicy::Batch,
                             masked ? &candidate_view : nullptr});
        ASSERT_NE(take, nullptr);
        ASSERT_EQ(fx.pin_requests->size(), 1u);
        EXPECT_EQ(fx.pin_requests->front(),
                  (nullable ? std::vector<int64_t>{4, 0, 2, 1, 3}
                            : std::vector<int64_t>{4, 0, 1, 3}));
        EXPECT_EQ(*fx.cell_reads, fx.pin_requests->front());
        fx.column.reset();
        fx.group.reset();
        const auto items = take->template Access<int32_t>();
        for (const auto i : {9, 4, 2, 6, 0, 8, 3, 1, 5, 7}) {
            if (!candidates[i]) {
                EXPECT_THROW(items[i], SegcoreError);
                EXPECT_THROW(take->IsValid(i), SegcoreError);
                continue;
            }
            const auto item = items[i];
            const auto valid =
                !nullable || (offsets[i] != 1 && offsets[i] != 3 &&
                              offsets[i] != 5 && offsets[i] != 8);
            EXPECT_EQ(item.is_valid, valid);
            EXPECT_EQ(take->IsValid(i), valid);
            EXPECT_EQ(item.data_skipped, offsets[i] == 5);
            EXPECT_EQ(item.value.has_value(), valid && offsets[i] != 5);
            if (item.value) {
                EXPECT_EQ(*item.value, offsets[i]);
            }
        }
        const auto owned = take->GetOwn();
        take.reset();
        EXPECT_EQ(owned.values.template data_as<int32_t>()[0], 12);
        EXPECT_EQ(owned.values.template data_as<int32_t>()[9], 10);
        EXPECT_TRUE(owned.data_skipped[2]);
        EXPECT_TRUE(owned.data_skipped[8]);
        EXPECT_EQ(fx.pin_requests->size(), 1u);
        const std::set<int64_t> resolved(fx.cell_reads->begin(),
                                         fx.cell_reads->end());
        EXPECT_EQ(fx.cell_reads->size(), resolved.size());
        EXPECT_EQ(resolved,
                  (nullable ? std::set<int64_t>{0, 1, 2, 3, 4}
                            : std::set<int64_t>{0, 1, 3, 4}));
    };
    for (const bool nullable : {false, true}) {
        for (const bool masked : {false, true}) {
            check.template operator()<int32_t>(nullable, masked);
            check.template operator()<int64_t>(nullable, masked);
        }
    }
}

TYPED_TEST(ColumnInterfaceTest,
           BatchTakeValidatesBeforePinAndDoesNotPinEmptyInput) {
    ColumnSpec spec{{2, 2}, {}, false};
    spec.data_type = DataType::INT32;
    auto fx = TypeParam::Create(spec);
    const int64_t invalid_offsets[]{0, 4};
    EXPECT_THROW(fx.column->Take(nullptr,
                                 {OffsetView::From(invalid_offsets, 2),
                                  TargetType::Int32,
                                  nullptr,
                                  TakePinPolicy::Batch}),
                 std::exception);
    EXPECT_TRUE(fx.pin_requests->empty());
    EXPECT_TRUE(fx.fetched->Snapshot().empty());
    const int32_t negative_offsets[]{0, -1};
    EXPECT_THROW(fx.column->Take(nullptr,
                                 {OffsetView::From(negative_offsets, 2),
                                  TargetType::Int32,
                                  nullptr,
                                  TakePinPolicy::Batch}),
                 std::exception);
    EXPECT_TRUE(fx.pin_requests->empty());
    EXPECT_TRUE(fx.fetched->Snapshot().empty());
    auto empty = fx.column->Take(
        nullptr,
        {OffsetView::From(static_cast<const int64_t*>(nullptr), 0),
         TargetType::Int32,
         nullptr,
         TakePinPolicy::Batch});
    ASSERT_NE(empty, nullptr);
    EXPECT_EQ(empty->Size(), 0);
    fx.column.reset();
    EXPECT_EQ(empty->GetOwn().size, 0);
    EXPECT_TRUE(fx.pin_requests->empty());
}

TEST(ColumnInterfaceTest, TakeRejectsMismatchedChunkRowsOnPin) {
    for (const int64_t rows : {1, 3}) {
        SCOPED_TRACE(rows);
        auto bytes = BuildChunkBuffer(rows, nullptr, false, 0);
        std::vector<std::unique_ptr<Chunk>> chunks;
        chunks.push_back(
            MakeFixedChunk(rows, false, bytes.data(), bytes.size()));
        auto slot = cachinglayer::Manager::GetInstance().CreateCacheSlot<Chunk>(
            std::make_unique<TestChunkTranslator>(std::vector<int64_t>{2},
                                                  "take_row_mismatch",
                                                  std::move(chunks)),
            nullptr);
        ChunkedColumn column(
            std::move(slot),
            MakeTestFieldMeta({{2}, {}, false, DataType::INT32}));

        // Row zero exists in both layouts. Reject the entire inconsistent cell.
        const int64_t row = 0;
        const auto offsets = OffsetView::From(&row, 1);
        auto lazy = column.Take(nullptr, {offsets, TargetType::Int32});
        ASSERT_NE(lazy, nullptr);
        try {
            lazy->Get<int32_t>(0);
            FAIL() << "expected a chunk row count mismatch";
        } catch (const SegcoreError& error) {
            EXPECT_EQ(error.get_error_code(), ErrorCode::DataFormatBroken);
        }
        EXPECT_THROW(
            column.Take(
                nullptr,
                {offsets, TargetType::Int32, nullptr, TakePinPolicy::Batch}),
            SegcoreError);
        column.ManualEvictCache();
        EXPECT_FALSE(column.CellsLoaded(&row, 1));
    }
}

TYPED_TEST(ColumnInterfaceTest, BatchTakePrunesOnlyNonNullablePreloadedSkips) {
    for (const bool nullable : {false, true}) {
        ColumnSpec spec{{2, 2}, {{false, true}, {true, true}}, nullable};
        spec.data_type = DataType::INT32;
        spec.dense_nullable_payload = true;
        auto fx = TypeParam::Create(spec);
        auto filter = std::make_shared<const detail::ColumnFilter>(
            detail::ColumnFilter::MetricsSource::PreloadedStatistics,
            [](int64_t cell_id) { return cell_id == 0; });
        const int64_t offsets[]{0, 3, 1};
        auto take =
            fx.column->Take(nullptr,
                            {OffsetView::From(offsets, std::size(offsets)),
                             TargetType::Int32,
                             filter,
                             TakePinPolicy::Batch});
        ASSERT_NE(take, nullptr);
        EXPECT_EQ(fx.pin_requests->size(), 1u);
        EXPECT_EQ(
            fx.pin_requests->front(),
            (nullable ? std::vector<int64_t>{0, 1} : std::vector<int64_t>{1}));
        EXPECT_EQ(*fx.cell_reads, fx.pin_requests->front());
        const auto first = take->template Get<int32_t>(0);
        EXPECT_EQ(first.is_valid, !nullable);
        EXPECT_TRUE(first.data_skipped);
        EXPECT_FALSE(first.value.has_value());
        EXPECT_EQ(*take->template Get<int32_t>(1).value, 3);
        EXPECT_TRUE(take->template Get<int32_t>(2).data_skipped);
        EXPECT_EQ(take->IsValid(0), !nullable);
        const auto owned = take->GetOwn();
        EXPECT_TRUE(owned.data_skipped[0]);
        EXPECT_FALSE(owned.data_skipped[1]);
        EXPECT_TRUE(owned.data_skipped[2]);
        EXPECT_EQ(fx.pin_requests->size(), 1u);
        EXPECT_EQ(
            *fx.cell_reads,
            (nullable ? std::vector<int64_t>{0, 1} : std::vector<int64_t>{1}));
    }
}

TYPED_TEST(ColumnInterfaceTest,
           BatchTakeAllSkippedRetainsAlignmentWithoutPins) {
    ColumnSpec spec{{2, 2, 2}, {}, false};
    spec.data_type = DataType::INT32;
    auto fx = TypeParam::Create(spec);
    std::array<int, 3> calls{};
    auto filter = std::make_shared<const detail::ColumnFilter>(
        detail::ColumnFilter::MetricsSource::PreloadedStatistics,
        [&calls](int64_t cell_id) {
            ++calls[cell_id];
            return true;
        });
    const int64_t offsets[]{5, 1, 4, 0, 5, 3};
    auto take = fx.column->Take(nullptr,
                                {OffsetView::From(offsets, std::size(offsets)),
                                 TargetType::Int32,
                                 std::move(filter),
                                 TakePinPolicy::Batch});
    ASSERT_NE(take, nullptr);
    EXPECT_EQ(calls, (std::array<int, 3>{1, 1, 1}));
    EXPECT_TRUE(fx.pin_requests->empty());
    EXPECT_TRUE(fx.fetched->Snapshot().empty());
    EXPECT_TRUE(fx.cell_reads->empty());
    fx.column.reset();
    fx.group.reset();
    for (int64_t i = 0; i < take->Size(); ++i) {
        const auto item = take->template Get<int32_t>(i);
        EXPECT_TRUE(item.is_valid);
        EXPECT_TRUE(item.data_skipped);
        EXPECT_FALSE(item.value.has_value());
        EXPECT_TRUE(take->IsValid(i));
    }
    const auto owned = take->GetOwn();
    ASSERT_TRUE(owned.data_skipped);
    for (int64_t i = 0; i < owned.size; ++i) {
        EXPECT_TRUE(owned.data_skipped[i]);
    }
    EXPECT_EQ(calls, (std::array<int, 3>{1, 1, 1}));
    EXPECT_TRUE(fx.pin_requests->empty());
}

TYPED_TEST(ColumnInterfaceTest,
           BatchTakeRetainsGenerationAndEvaluatesLoadedFiltersAfterPin) {
    ColumnSpec spec{{2, 2}, {}, false};
    spec.data_type = DataType::INT32;
    auto fx = TypeParam::Create(spec);
    const int64_t offsets[]{3, 0, 3};
    int calls = 0;
    auto filter = std::make_shared<const detail::ColumnFilter>(
        detail::ColumnFilter::MetricsSource::LoadedPayload,
        [&calls, &fx, &offsets](int64_t cell_id) {
            ++calls;
            EXPECT_TRUE(fx.column->CellsLoaded(offsets, std::size(offsets)));
            return cell_id == 0;
        });
    auto take = fx.column->Take(nullptr,
                                {OffsetView::From(offsets, std::size(offsets)),
                                 TargetType::Int32,
                                 std::move(filter),
                                 TakePinPolicy::Batch});
    ASSERT_NE(take, nullptr);
    EXPECT_EQ(calls, 0);
    EXPECT_EQ(*take->template Get<int32_t>(0).value, 3);
    EXPECT_TRUE(take->template Get<int32_t>(1).data_skipped);
    EXPECT_EQ(*take->template Get<int32_t>(2).value, 3);
    EXPECT_EQ(calls, 2);
    fx.column.reset();
    fx.group.reset();
    EXPECT_EQ(*take->template Get<int32_t>(2).value, 3);
    EXPECT_TRUE(take->template Get<int32_t>(1).data_skipped);
    EXPECT_EQ(fx.pin_requests->size(), 1u);
}

TEST(ColumnPlannerTest, LocatesSegmentOffsets) {
    RawColumnPlanner planner(std::vector<int64_t>{0, 3, 5});
    EXPECT_EQ(planner.NumCells(), 2);
    EXPECT_EQ(planner.NumRows(), 5);
    EXPECT_EQ(planner.CellBoundaries(), (std::vector<int64_t>{0, 3, 5}));

    const auto last = planner.Locate(4);
    EXPECT_EQ(last.cell_id, 1);
    EXPECT_EQ(last.cell_offset, 1);
    const auto first = planner.Locate(1);
    EXPECT_EQ(first.cell_id, 0);
    EXPECT_EQ(first.cell_offset, 1);
    const auto boundary = planner.Locate(3);
    EXPECT_EQ(boundary.cell_id, 1);
    EXPECT_EQ(boundary.cell_offset, 0);

    RawColumnPlanner single_cell(std::vector<int64_t>{0, 5});
    const auto single_cell_last = single_cell.Locate(4);
    EXPECT_EQ(single_cell_last.cell_id, 0);
    EXPECT_EQ(single_cell_last.cell_offset, 4);
}

TEST(ColumnPlannerTest, BorrowsStableBoundariesAndOwnsTemporaryBoundaries) {
    const std::vector<int64_t> stable_boundaries{0, 3, 5};
    RawColumnPlanner borrowed(stable_boundaries);
    EXPECT_EQ(borrowed.CellBoundaries().data(), stable_boundaries.data());

    RawColumnPlanner owned(std::vector<int64_t>{0, 2, 5});
    EXPECT_EQ(owned.CellBoundaries(), (std::vector<int64_t>{0, 2, 5}));
    EXPECT_EQ(owned.NumRows(), 5);
}

TEST(ColumnPlannerTest, BatchStrategiesPreserveOrderForBothOffsetWidths) {
    for (const auto& boundaries : std::vector<std::vector<int64_t>>{
             {0, 8}, {0, 0, 3, 3, 5, 5, 8, 8}, {0, 1, 2, 3, 1'000'000}}) {
        int64_t bucket_order = 0;
        std::vector<int64_t> buckets;
        segcore::storagev1translator::virtual_chunk_config(
            boundaries.back(),
            boundaries.size() - 1,
            boundaries,
            bucket_order,
            buckets);
        const std::vector<int64_t> offsets64{
            boundaries.back() - 1, 0, 3, 2, 1, 3, 0};
        const std::vector<int32_t> offsets32(offsets64.begin(),
                                             offsets64.end());
        const RawColumnPlanner reference(boundaries);
        for (const auto strategy : {OffsetLookupStrategy::PerOffset,
                                    OffsetLookupStrategy::BatchBinary,
                                    OffsetLookupStrategy::Bucket}) {
            const RawColumnPlanner planner(
                boundaries,
                OffsetLookupOptions{strategy, bucket_order, &buckets});
            for (const auto offsets :
                 {OffsetView::From(offsets64.data(), offsets64.size()),
                  OffsetView::From(offsets32.data(), offsets32.size())}) {
                const auto [cells, cell_offsets] = planner.LocateBatch(offsets);
                ASSERT_EQ(cells.size(), offsets64.size());
                ASSERT_EQ(cell_offsets.size(), offsets64.size());
                for (size_t i = 0; i < offsets64.size(); ++i) {
                    const auto expected = reference.Locate(offsets64[i]);
                    EXPECT_EQ(cells[i], expected.cell_id);
                    EXPECT_EQ(cell_offsets[i], expected.cell_offset);
                }
            }
        }
    }
}

TEST(ColumnPlannerTest, BatchStrategiesValidateOffsetsAndAllowEmptyRequests) {
    const std::vector<int64_t> boundaries{0, 0, 2, 2, 5, 5};
    int64_t bucket_order = 0;
    std::vector<int64_t> buckets;
    segcore::storagev1translator::virtual_chunk_config(
        5, 5, boundaries, bucket_order, buckets);
    for (const auto strategy : {OffsetLookupStrategy::PerOffset,
                                OffsetLookupStrategy::BatchBinary,
                                OffsetLookupStrategy::Bucket}) {
        const RawColumnPlanner planner(
            boundaries, OffsetLookupOptions{strategy, bucket_order, &buckets});
        const int64_t first = 1;
        EXPECT_THROW(OffsetView::Range(-1, 1), SegcoreError);
        EXPECT_THROW(OffsetView::Range(0, -1), SegcoreError);
        EXPECT_THROW(OffsetView::Range(std::numeric_limits<int64_t>::max(), 2),
                     SegcoreError);
        EXPECT_THROW(planner.LocateBatch(OffsetView::Range(4, 2)),
                     SegcoreError);
        const auto [cells, local] =
            planner.LocateBatch(OffsetView::Range(first, 4));
        EXPECT_EQ(cells, (std::vector<int64_t>{1, 3, 3, 3}));
        EXPECT_EQ(local, (std::vector<int64_t>{1, 0, 1, 2}));
        for (const int64_t invalid : {-1, 5}) {
            const int64_t offsets64[]{0, invalid};
            const int32_t offsets32[]{0, static_cast<int32_t>(invalid)};
            EXPECT_THROW(planner.LocateBatch(OffsetView::From(offsets64, 2)),
                         std::exception);
            EXPECT_THROW(planner.LocateBatch(OffsetView::From(offsets32, 2)),
                         std::exception);
        }
        for (const auto offsets :
             {OffsetView::From(static_cast<const int32_t*>(nullptr), 0),
              OffsetView::From(static_cast<const int64_t*>(nullptr), 0),
              OffsetView::Range(0, 0)}) {
            const auto result = planner.LocateBatch(offsets);
            EXPECT_TRUE(result.first.empty());
            EXPECT_TRUE(result.second.empty());
        }
        EXPECT_THROW(planner.LocateBatch(OffsetView::From(
                         static_cast<const int64_t*>(nullptr), 1)),
                     std::exception);
        EXPECT_THROW(planner.LocateBatch(OffsetView::From(
                         static_cast<const int64_t*>(nullptr), -1)),
                     std::exception);
    }
}

TEST(ColumnPlannerTest, RejectsInvalidBucketConfiguration) {
    const std::vector<int64_t> boundaries{0, 3, 8};
    const std::vector<int64_t> short_index{0};
    EXPECT_THROW((RawColumnPlanner(boundaries,
                                   {OffsetLookupStrategy::Bucket, 0, nullptr})),
                 std::exception);
    EXPECT_THROW(
        (RawColumnPlanner(boundaries,
                          {OffsetLookupStrategy::Bucket, 63, &short_index})),
        std::exception);
    EXPECT_THROW(
        (RawColumnPlanner(boundaries,
                          {OffsetLookupStrategy::Bucket, 0, &short_index})),
        std::exception);
    EXPECT_THROW(
        (RawColumnPlanner(boundaries,
                          {static_cast<OffsetLookupStrategy>(99), 0, nullptr})),
        std::exception);
}

TEST(ColumnPlannerTest, EmptyColumnsHaveNoLocationsForAnyBatchStrategy) {
    const std::vector<int64_t> buckets;
    for (const auto& boundaries :
         std::vector<std::vector<int64_t>>{{0, 0}, {0, 0, 0}}) {
        for (const auto strategy : {OffsetLookupStrategy::PerOffset,
                                    OffsetLookupStrategy::BatchBinary,
                                    OffsetLookupStrategy::Bucket}) {
            const RawColumnPlanner planner(boundaries, {strategy, 0, &buckets});
            const auto result = planner.LocateBatch(OffsetView{});
            EXPECT_TRUE(result.first.empty());
            EXPECT_TRUE(result.second.empty());
            const int64_t invalid = 0;
            EXPECT_THROW(planner.LocateBatch(OffsetView::From(&invalid, 1)),
                         std::exception);
        }
    }
}

TYPED_TEST(ColumnInterfaceTest,
           BatchTakeReadsInt32OffsetsWithoutChangingInputOrPinOrder) {
    ColumnSpec spec{{2, 3, 1}, {}, false};
    spec.data_type = DataType::INT32;
    auto fx = TypeParam::Create(spec);
    std::vector<int32_t> offsets{5, 0, 3, 5, 2};
    const auto original = offsets;
    auto take =
        fx.column->Take(nullptr,
                        {OffsetView::From(offsets.data(), offsets.size()),
                         TargetType::Int32,
                         nullptr,
                         TakePinPolicy::Batch});
    ASSERT_NE(take, nullptr);
    EXPECT_EQ(offsets, original);
    EXPECT_EQ(*fx.pin_requests, (std::vector<std::vector<int64_t>>{{2, 0, 1}}));
    const auto items = take->template Access<int32_t>();
    for (int64_t i = 0; i < items.Size(); ++i) {
        ASSERT_TRUE(items[i].is_valid);
        EXPECT_EQ(*items[i].value, original[i]);
    }
    EXPECT_EQ(fx.pin_requests->size(), 1);
}

TYPED_TEST(ColumnInterfaceTest,
           TakeReadsUnsignedPostingOffsetsWithoutCopyingOrReordering) {
    ColumnSpec spec{{2, 3, 1}, {}, false};
    spec.data_type = DataType::INT32;
    for (const auto policy :
         {TakePinPolicy::Batch, TakePinPolicy::CurrentCell}) {
        auto fx = TypeParam::Create(spec);
        const uint32_t offsets[] = {5, 0, 3, 5, 2};
        auto take = fx.column->Take(
            nullptr,
            {OffsetView::From(offsets, 5), TargetType::Int32, nullptr, policy});
        ASSERT_NE(take, nullptr);
        const auto items = take->template Access<int32_t>();
        for (int i = 0; i < 5; ++i) {
            ASSERT_TRUE(items[i].value.has_value());
            EXPECT_EQ(*items[i].value, offsets[i]);
        }
        if (policy == TakePinPolicy::Batch) {
            EXPECT_EQ(*fx.pin_requests,
                      (std::vector<std::vector<int64_t>>{{2, 0, 1}}));
        }
        const uint32_t invalid = std::numeric_limits<uint32_t>::max();
        EXPECT_THROW(
            {
                auto bad = fx.column->Take(nullptr,
                                           {OffsetView::From(&invalid, 1),
                                            TargetType::Int32,
                                            nullptr,
                                            policy});
                (void)bad->template Get<int32_t>(0);
            },
            std::exception);
    }
}

TYPED_TEST(ColumnInterfaceTest,
           ValidityOnlyTakeHasNoDataAndIgnoresDataFilters) {
    for (const bool nullable : {false, true}) {
        for (const auto policy :
             {TakePinPolicy::Batch, TakePinPolicy::CurrentCell}) {
            ColumnSpec spec{{2, 2}, {{true, false}, {false, true}}, nullable};
            spec.data_type = DataType::INT32;
            spec.dense_nullable_payload = true;
            auto fx = TypeParam::Create(spec);
            const int64_t offsets[] = {3, 0, 2, 1, 99};
            TargetBitmap mask(5, true);
            mask[4] = false;
            const auto mask_view = mask.view();
            TakeOptions options;
            options.offsets = OffsetView::From(offsets, 5);
            options.pin_policy = policy;
            options.candidate_mask = &mask_view;
            options.filter = std::make_shared<detail::ColumnFilter>(
                detail::ColumnFilter::MetricsSource::PreloadedStatistics,
                [](int64_t) {
                    ADD_FAILURE() << "validity evaluated data filter";
                    return true;
                });
            auto result = fx.column->Take(nullptr, options);
            ASSERT_NE(result, nullptr);
            for (int i = 0; i < 4; ++i) {
                EXPECT_EQ(result->IsValid(i),
                          !nullable || offsets[i] == 0 || offsets[i] == 3);
            }
            EXPECT_THROW(result->IsValid(4), std::exception);
            EXPECT_THROW(result->template Get<int32_t>(0), std::exception);
            auto own = result->GetOwn();
            EXPECT_TRUE(own.values.empty());
            EXPECT_EQ(own.size, 5);
            for (int i = 0; i < 4; ++i) {
                EXPECT_EQ(result->IsValid(i),
                          !nullable || offsets[i] == 0 || offsets[i] == 3);
            }
            EXPECT_THROW(result->IsValid(4), std::exception);
            result.reset();
            for (int i = 0; i < 4; ++i) {
                EXPECT_EQ(!own.validity || own.validity[i],
                          !nullable || offsets[i] == 0 || offsets[i] == 3);
            }
            if (!nullable) {
                EXPECT_TRUE(fx.pin_requests->empty());
            } else {
                EXPECT_FALSE(fx.pin_requests->empty());
            }
        }
    }
}

TYPED_TEST(ColumnInterfaceTest, FixedWidthTakeReadsValidityByLogicalPosition) {
    ColumnSpec spec{{4}, {{true, false, true, false}}, /*nullable=*/true};
    spec.data_type = DataType::INT32;
    spec.dense_nullable_payload = true;
    auto fx = TypeParam::Create(spec);

    const FixedVector<int32_t> offsets{3, 0, 1, 2};
    auto take = fx.column->Take(
        nullptr,
        ColumnInterface::TakeOptions{
            ColumnInterface::OffsetView::From(
                offsets.data(), static_cast<int64_t>(offsets.size())),
            ColumnInterface::TargetType::Int32});
    ASSERT_NE(take, nullptr);
    ASSERT_EQ(take->Size(), 4);
    EXPECT_FALSE(take->IsValid(0));
    EXPECT_TRUE(take->IsValid(1));
    EXPECT_FALSE(take->IsValid(2));
    EXPECT_TRUE(take->IsValid(3));
    ASSERT_EQ(fx.pin_requests->size(), 1u);
    EXPECT_EQ(fx.pin_requests->front(), (std::vector<int64_t>{0}));
}

TYPED_TEST(ColumnInterfaceTest,
           NonNullableTakeIsValidRejectsInvalidOffsetWithoutPinning) {
    ColumnSpec spec{{3, 2}, {}, /*nullable=*/false};
    spec.data_type = DataType::INT32;
    auto fx = TypeParam::Create(spec);

    const FixedVector<int32_t> offsets{5, -1};
    auto take = fx.column->Take(
        nullptr,
        ColumnInterface::TakeOptions{
            ColumnInterface::OffsetView::From(offsets.data(), 2),
            ColumnInterface::TargetType::Int32});
    ASSERT_NE(take, nullptr);

    EXPECT_THROW(take->IsValid(0), std::exception);
    EXPECT_THROW(take->IsValid(1), std::exception);
    EXPECT_THROW(take->template Get<int32_t>(0), std::exception);
    EXPECT_THROW(take->template Get<int32_t>(1), std::exception);
    EXPECT_TRUE(fx.pin_requests->empty());
}

TYPED_TEST(ColumnInterfaceTest,
           RawTakeLazyPinAccessorKeepsColumnGenerationAlive) {
    ColumnSpec spec{{2, 2}, {}, /*nullable=*/false};
    spec.data_type = DataType::INT32;
    auto fx = TypeParam::Create(spec);

    const FixedVector<int32_t> offsets{3, 2, 0};
    auto take = fx.column->Take(
        nullptr,
        ColumnInterface::TakeOptions{
            ColumnInterface::OffsetView::From(
                offsets.data(), static_cast<int64_t>(offsets.size())),
            ColumnInterface::TargetType::Int32});
    ASSERT_NE(take, nullptr);
    EXPECT_TRUE(fx.pin_requests->empty());

    fx.column.reset();
    EXPECT_EQ(*take->template Get<int32_t>(0).value, 3);
    EXPECT_EQ(*take->template Get<int32_t>(1).value, 2);
    // Validity can locate another Cell without pinning it on a required field.
    EXPECT_TRUE(take->IsValid(2));
    ASSERT_EQ(fx.pin_requests->size(), 1u);
    EXPECT_EQ(*take->template Get<int32_t>(2).value, 0);
    ASSERT_EQ(fx.pin_requests->size(), 2u);
    EXPECT_EQ((*fx.pin_requests)[0], (std::vector<int64_t>{1}));
    EXPECT_EQ((*fx.pin_requests)[1], (std::vector<int64_t>{0}));
}

TYPED_TEST(ColumnInterfaceTest, RawTakeDefersCellPlanning) {
    ColumnSpec spec{{2, 2}, {}, /*nullable=*/false};
    spec.data_type = DataType::INT32;
    auto fx = TypeParam::Create(spec);
    auto filter_calls = std::make_shared<std::vector<int>>(2, 0);
    auto filter = std::make_shared<const detail::ColumnFilter>(
        detail::ColumnFilter::MetricsSource::PreloadedStatistics,
        [filter_calls](int64_t cell_id) {
            ++(*filter_calls)[cell_id];
            return false;
        });

    const auto offsets = FixedVector<int32_t>{0, 3, 1};
    auto take = fx.column->Take(
        nullptr,
        ColumnInterface::TakeOptions{
            ColumnInterface::OffsetView::From(
                offsets.data(), static_cast<int64_t>(offsets.size())),
            ColumnInterface::TargetType::Int32,
            std::move(filter)});
    ASSERT_NE(take, nullptr);
    EXPECT_EQ(*filter_calls, (std::vector<int>{0, 0}));
    EXPECT_TRUE(fx.pin_requests->empty());

    // Physical planning is performed only for positions that are consumed.
    EXPECT_EQ(*take->template Get<int32_t>(1).value, 3);
    EXPECT_EQ(*filter_calls, (std::vector<int>{0, 1}));
    EXPECT_EQ(*take->template Get<int32_t>(1).value, 3);
    EXPECT_EQ(*filter_calls, (std::vector<int>{0, 1}));
    EXPECT_EQ(*take->template Get<int32_t>(0).value, 0);
    EXPECT_EQ(*filter_calls, (std::vector<int>{1, 1}));
}

TYPED_TEST(ColumnInterfaceTest,
           RawTakeGetOwnMaterializesOrderedIndependentData) {
    ColumnSpec spec{{3, 2},
                    {{true, false, true}, {false, true}},
                    /*nullable=*/true};
    spec.data_type = DataType::INT32;
    spec.dense_nullable_payload = true;
    auto fx = TypeParam::Create(spec);

    const FixedVector<int32_t> offsets{4, 0, 3, 2};
    auto take = fx.column->Take(
        nullptr,
        ColumnInterface::TakeOptions{
            ColumnInterface::OffsetView::From(
                offsets.data(), static_cast<int64_t>(offsets.size())),
            ColumnInterface::TargetType::Int32});
    ASSERT_NE(take, nullptr);
    EXPECT_FALSE(take->IsOwned());
    EXPECT_TRUE(fx.pin_requests->empty());
    auto owned = take->GetOwn();
    EXPECT_TRUE(take->IsOwned());
    ASSERT_EQ(owned.size, 4);
    ASSERT_NE(owned.owner, nullptr);
    ASSERT_TRUE(owned.validity);
    take.reset();

    const auto* values = owned.values.template data_as<int32_t>();
    EXPECT_EQ(values[0], 4);
    EXPECT_EQ(values[1], 0);
    EXPECT_EQ(values[2], 3);
    EXPECT_EQ(values[3], 2);
    EXPECT_TRUE(owned.validity[0]);
    EXPECT_TRUE(owned.validity[1]);
    EXPECT_FALSE(owned.validity[2]);
    EXPECT_TRUE(owned.validity[3]);
    ASSERT_EQ(fx.pin_requests->size(), 2u);
    EXPECT_EQ((*fx.pin_requests)[0], (std::vector<int64_t>{1}));
    EXPECT_EQ((*fx.pin_requests)[1], (std::vector<int64_t>{0}));
}

TYPED_TEST(ColumnInterfaceTest,
           RawTakeGetOwnOmitsSkipMaskWhenFilterMatchesNoCell) {
    ColumnSpec spec{{3, 2}, {}, /*nullable=*/false};
    spec.data_type = DataType::INT32;
    auto fx = TypeParam::Create(spec);
    auto filter = std::make_shared<const detail::ColumnFilter>(
        detail::ColumnFilter::MetricsSource::PreloadedStatistics,
        [](int64_t) { return false; });

    const FixedVector<int32_t> offsets{4, 0, 3, 2};
    auto take = fx.column->Take(
        nullptr,
        ColumnInterface::TakeOptions{
            ColumnInterface::OffsetView::From(
                offsets.data(), static_cast<int64_t>(offsets.size())),
            ColumnInterface::TargetType::Int32,
            std::move(filter)});
    ASSERT_NE(take, nullptr);

    const auto owned = take->GetOwn();
    ASSERT_EQ(owned.size, static_cast<int64_t>(offsets.size()));
    EXPECT_FALSE(owned.data_skipped);
    const auto* values = owned.values.template data_as<int32_t>();
    EXPECT_EQ(values[0], 4);
    EXPECT_EQ(values[1], 0);
    EXPECT_EQ(values[2], 3);
    EXPECT_EQ(values[3], 2);
}

TEST(ColumnInterfaceTest, RawTakeGetOwnPreservesValidEmptyArrayMetadata) {
    auto fx = CreateNullableArrayColumn({{}});
    const FixedVector<int32_t> offsets{0, 1};
    auto take = fx.column->Take(
        nullptr,
        ColumnInterface::TakeOptions{
            ColumnInterface::OffsetView::From(offsets.data(), 2),
            ColumnInterface::TargetType::ArrayView});
    ASSERT_NE(take, nullptr);
    ASSERT_TRUE(take->IsValid(0));
    ASSERT_FALSE(take->IsValid(1));

    auto owned = take->GetOwn();
    ASSERT_EQ(owned.size, 2);
    ASSERT_TRUE(owned.validity);
    const auto* arrays = owned.values.data_as<ArrayView>();
    EXPECT_EQ(arrays[0].length(), 0);
    EXPECT_EQ(arrays[0].output_data().data_case(), ScalarFieldProto::kLongData);
    EXPECT_NE(arrays[0].data(), nullptr);
    EXPECT_EQ(arrays[1].output_data().data_case(),
              ScalarFieldProto::DATA_NOT_SET);
    EXPECT_EQ(arrays[1].data(), nullptr);
}

TEST(ColumnInterfaceTest, ReadArrayLengthsPreservesRowValidityAndOrder) {
    auto fx = CreateNullableArrayColumn({{}, {}});
    constexpr auto null = std::nullopt;
    EXPECT_EQ(CollectArrayLengths(*fx.column, ColumnInterface::RowRange{1, 3}),
              (ArrayLengths{null, 0, null}));
    EXPECT_EQ(CollectArrayLengths(*fx.column, OffsetView::Range(1, 3)),
              (ArrayLengths{null, 0, null}));
    const int32_t offsets[]{3, 0, 2, 3};
    EXPECT_EQ(CollectArrayLengths(*fx.column, OffsetView::From(offsets, 4)),
              (ArrayLengths{null, 0, 0, null}));
    EXPECT_THROW(
        CollectArrayLengths(*fx.column, ColumnInterface::RowRange{3, 2}),
        SegcoreError);
}

// Cells of 1500, 70 and 2100 rows: ranges and offsets cross the 1024-row
// batch bound, Cell bounds and 64-row word bounds.
class ColumnInterfaceArrayLengthTest
    : public testing::TestWithParam<std::tuple<bool, bool>> {};

TEST_P(ColumnInterfaceArrayLengthTest, RangesAndOffsetsAcrossCellsAndBatches) {
    const auto [native, nullable] = GetParam();
    const std::vector<int64_t> cells{1500, 70, 2100};
    const auto fx = CreateArrayLengthColumn(cells, nullable, native);
    const auto expected = ExpectedArrayLengths(cells, nullable);
    const auto total = static_cast<int64_t>(expected.size());
    ASSERT_EQ(static_cast<int64_t>(fx.column->NumRows()), total);
    auto slice = [&](int64_t start, int64_t count) {
        return ArrayLengths(expected.begin() + start,
                            expected.begin() + start + count);
    };

    for (const auto& [start, count] :
         std::vector<std::pair<int64_t, int64_t>>{{0, total},
                                                  {0, 1},
                                                  {1000, 700},
                                                  {1499, 2},
                                                  {1501, 1100},
                                                  {total - 65, 65},
                                                  {total, 0}}) {
        EXPECT_EQ(CollectArrayLengths(*fx.column,
                                      ColumnInterface::RowRange{start, count}),
                  slice(start, count))
            << "range " << start << "+" << count;
    }

    // Offsets that jump across Cells and back, repeat rows, and include a
    // consecutive run longer than one batch.
    std::vector<int64_t> offsets{5, 1600, 6, total - 1, 1569, 1570, 0, 1499};
    for (int64_t row = 1400; row < 3000; ++row) {
        offsets.push_back(row);
    }
    offsets.insert(offsets.end(), {7, 1500, 7, 3000, 2});
    ArrayLengths expected_offsets;
    for (const auto row : offsets) {
        expected_offsets.push_back(expected[row]);
    }
    EXPECT_EQ(CollectArrayLengths(
                  *fx.column,
                  OffsetView::From(offsets.data(),
                                   static_cast<int64_t>(offsets.size()))),
              expected_offsets);

    const int64_t outside[]{0, total};
    EXPECT_THROW(CollectArrayLengths(*fx.column, OffsetView::From(outside, 2)),
                 SegcoreError);
}

INSTANTIATE_TEST_SUITE_P(
    Layouts,
    ColumnInterfaceArrayLengthTest,
    testing::Combine(testing::Bool(), testing::Bool()),
    [](const testing::TestParamInfo<std::tuple<bool, bool>>& info) {
        return std::string(std::get<0>(info.param) ? "Native" : "Legacy") +
               (std::get<1>(info.param) ? "Nullable" : "NotNullable");
    });

TEST(ColumnInterfaceTest, ArrayTakeDataBindingFollowsEachPin) {
    for (const auto policy :
         {TakePinPolicy::CurrentCell, TakePinPolicy::Batch}) {
        auto fx = CreateNullableArrayColumn({{}, {}});
        const int64_t offsets[]{2, 0, 3, 1, 2};
        auto take = fx.column->Take(nullptr,
                                    {OffsetView::From(offsets, 5),
                                     TargetType::ArrayView,
                                     nullptr,
                                     policy});
        ASSERT_NE(take, nullptr);
        const auto items = take->Access<ArrayView>();
        for (const auto i : {0, 1, 4, 2, 3, 0}) {
            const auto item = items[i];
            ASSERT_EQ(item.is_valid, offsets[i] % 2 == 0);
            if (item.is_valid) {
                ASSERT_TRUE(item.value);
                EXPECT_EQ(item.value->length(), 0);
            }
        }
        const auto own = take->GetOwn();
        fx.column.reset();
        EXPECT_EQ(own.values.data_as<ArrayView>()[0].length(), 0);
        EXPECT_FALSE(own.validity[2]);
        EXPECT_EQ(take->Get<ArrayView>(1).value->length(), 0);
    }
}

TEST(ColumnInterfaceTest, ArrayTakeChecksNewSourceOnlyWhenReadingData) {
    for (const auto policy :
         {TakePinPolicy::CurrentCell, TakePinPolicy::Batch}) {
        auto fx = CreateNullableArrayColumn({{}, {}}, true);
        const int64_t offsets[]{0, 2, 3, 0};
        auto options = TakeOptions{OffsetView::From(offsets, 4),
                                   TargetType::ArrayView,
                                   nullptr,
                                   policy};
        auto take = fx.column->Take(nullptr, options);
        ASSERT_NE(take, nullptr);
        EXPECT_EQ(take->Get<ArrayView>(0).value->length(), 0);
        EXPECT_TRUE(take->IsValid(1));
        EXPECT_FALSE(take->IsValid(2));
        EXPECT_FALSE(take->Get<ArrayView>(2).value);
        EXPECT_THROW(take->Get<ArrayView>(1), SegcoreError);
        EXPECT_EQ(take->Get<ArrayView>(3).value->length(), 0);
        EXPECT_THROW(take->GetOwn(), SegcoreError);

        options.filter = std::make_shared<const detail::ColumnFilter>(
            detail::ColumnFilter::MetricsSource::PreloadedStatistics,
            [](int64_t) { return true; });
        auto skipped = fx.column->Take(nullptr, options);
        ASSERT_NE(skipped, nullptr);
        EXPECT_TRUE(skipped->Get<ArrayView>(1).data_skipped);
        EXPECT_FALSE(skipped->Get<ArrayView>(2).is_valid);
        EXPECT_NO_THROW(skipped->GetOwn());
    }
}

TEST(ColumnInterfaceTest, ArrayScanChecksNewSourceOnlyWhenReadingData) {
    for (const auto policy :
         {ScanPinPolicy::ResultOwned, ScanPinPolicy::CursorOwned}) {
        auto fx = CreateNullableArrayColumn({{}, {}}, true);
        auto options = ScanOptions::ForData(0, TargetType::ArrayView, policy);
        auto cursor = fx.column->Scan(nullptr, options);
        ASSERT_NE(cursor, nullptr);
        ScanBatch batch;
        for (int i = 0; i < 2; ++i) {
            ASSERT_TRUE(cursor->Next(1, ScanReadMode::DataAndValidity, &batch));
            EXPECT_EQ(batch.row_id_start, i);
        }
        ASSERT_TRUE(cursor->Next(1, ScanReadMode::ValidityOnly, &batch));
        EXPECT_EQ(batch.row_id_start, 2);
        EXPECT_TRUE(IsScanRowValid(batch, 0));
        EXPECT_THROW(cursor->Next(1, ScanReadMode::DataAndValidity, &batch),
                     SegcoreError);

        options.filter = std::make_shared<const detail::ColumnFilter>(
            detail::ColumnFilter::MetricsSource::PreloadedStatistics,
            [](int64_t) { return true; });
        auto skipped = fx.column->Scan(nullptr, options);
        for (int i = 0; i < 2; ++i) {
            ASSERT_TRUE(
                skipped->Next(2, ScanReadMode::DataAndValidity, &batch));
            EXPECT_TRUE(batch.data_skipped);
            EXPECT_TRUE(IsScanRowValid(batch, 0));
            EXPECT_FALSE(IsScanRowValid(batch, 1));
        }
    }
}

TYPED_TEST(ColumnInterfaceTest, TakeDataBindingValidatesPhysicalSource) {
    ColumnSpec spec{{2}, {{true, false}}, true};
    spec.data_type = DataType::ARRAY;
    spec.dense_nullable_payload = true;
    // Intentionally supplies a fixed-width Cell for a recursive ARRAY field.
    auto fx = TypeParam::Create(spec);
    const int64_t offsets[]{0, 1};
    for (const auto policy :
         {TakePinPolicy::CurrentCell, TakePinPolicy::Batch}) {
        auto take = fx.column->Take(nullptr,
                                    {OffsetView::From(offsets, 2),
                                     TargetType::ArrayValueView,
                                     nullptr,
                                     policy});
        ASSERT_NE(take, nullptr);
        EXPECT_TRUE(take->IsValid(0));
        EXPECT_FALSE(take->template Get<ArrayValueView>(1).is_valid);
        EXPECT_THROW(take->template Get<ArrayValueView>(0), SegcoreError);
        EXPECT_THROW(take->GetOwn(), SegcoreError);
    }
}

TYPED_TEST(ColumnInterfaceTest, TakeGetRejectsMismatchedFixedType) {
    ColumnSpec spec{{2}, {}, /*nullable=*/false};
    spec.data_type = DataType::INT32;
    auto fx = TypeParam::Create(spec);

    const FixedVector<int32_t> offsets{0};
    auto take = fx.column->Take(
        nullptr,
        ColumnInterface::TakeOptions{
            ColumnInterface::OffsetView::From(offsets.data(), 1),
            ColumnInterface::TargetType::Int32});
    ASSERT_NE(take, nullptr);
    EXPECT_THROW(take->template Get<int64_t>(0), std::exception);
}

TYPED_TEST(ColumnInterfaceTest, FixedWidthDataScanRejectsMismatchedTargetType) {
    ColumnSpec spec{{3}, {}, /*nullable=*/false};
    spec.data_type = DataType::INT32;
    auto fx = TypeParam::Create(spec);

    EXPECT_THROW(
        fx.column->Scan(nullptr,
                        ColumnInterface::ScanOptions::ForData(
                            0, ColumnInterface::TargetType::StringView)),
        std::exception);
}

TEST(ColumnInterfaceTest, VarcharPrimaryKeyUsesStringViewScanCursor) {
    // Primary-key metadata does not change the underlying column
    // representation: a user-defined VARCHAR PK uses the regular string
    // column and must therefore resolve to a StringView scan cursor.
    const std::vector<std::string> values{"alpha", "beta", "gamma"};
    auto buffer = BuildStringChunkBuffer(values);
    auto guard = std::make_shared<ChunkMmapGuard>(nullptr, 0, "");
    std::vector<std::unique_ptr<Chunk>> chunks;
    chunks.push_back(
        std::make_unique<StringChunk>(static_cast<int32_t>(values.size()),
                                      buffer.data(),
                                      buffer.size(),
                                      /*nullable=*/false,
                                      std::move(guard)));
    auto translator = std::make_unique<TestChunkTranslator>(
        std::vector<int64_t>{static_cast<int64_t>(values.size())},
        "varchar_pk_scan",
        std::move(chunks));
    FieldMeta field_meta(FieldName("varchar_pk"),
                         FieldId(kTestFieldId),
                         DataType::VARCHAR,
                         /*nullable=*/false,
                         std::nullopt);
    auto slot = cachinglayer::Manager::GetInstance().CreateCacheSlot<Chunk>(
        std::move(translator), nullptr);
    auto pin_requests = std::make_shared<std::vector<std::vector<int64_t>>>();
    auto column = std::make_shared<ScanCountingStringColumn>(
        std::move(slot), field_meta, pin_requests);

    auto cursor = column->Scan(nullptr,
                               ColumnInterface::ScanOptions::ForData(
                                   0, ColumnInterface::TargetType::StringView));
    ASSERT_NE(cursor, nullptr);
    EXPECT_TRUE(pin_requests->empty());

    ColumnInterface::ScanBatch batch;
    ASSERT_TRUE(cursor->Next(static_cast<int64_t>(values.size()),
                             ColumnInterface::ScanReadMode::DataAndValidity,
                             &batch));
    EXPECT_EQ(batch.values.target_type,
              ColumnInterface::TargetType::StringView);
    const auto* scanned = batch.values.data_as<std::string_view>();
    ASSERT_EQ(batch.size, static_cast<int64_t>(values.size()));
    for (size_t i = 0; i < values.size(); ++i) {
        EXPECT_EQ(scanned[i], values[i]);
    }
    ASSERT_EQ(pin_requests->size(), 1u);
    EXPECT_EQ(pin_requests->front(), (std::vector<int64_t>{0}));
}

TEST(ColumnInterfaceTest, VarcharTakeBuildsOnlyRequestedOrderedViews) {
    const std::vector<std::string> values{"alpha", "beta", "gamma", "delta"};
    auto buffer = BuildStringChunkBuffer(values);
    auto guard = std::make_shared<ChunkMmapGuard>(nullptr, 0, "");
    std::vector<std::unique_ptr<Chunk>> chunks;
    chunks.push_back(
        std::make_unique<StringChunk>(static_cast<int32_t>(values.size()),
                                      buffer.data(),
                                      buffer.size(),
                                      /*nullable=*/false,
                                      std::move(guard)));
    auto translator = std::make_unique<TestChunkTranslator>(
        std::vector<int64_t>{static_cast<int64_t>(values.size())},
        "varchar_take",
        std::move(chunks));
    FieldMeta field_meta(FieldName("varchar"),
                         FieldId(kTestFieldId),
                         DataType::VARCHAR,
                         /*nullable=*/false,
                         std::nullopt);
    auto slot = cachinglayer::Manager::GetInstance().CreateCacheSlot<Chunk>(
        std::move(translator), nullptr);
    auto pin_requests = std::make_shared<std::vector<std::vector<int64_t>>>();
    struct SingleRowStringColumn : ScanCountingStringColumn {
        using ScanCountingStringColumn::ScanCountingStringColumn;
        ChunkReadMode
        GetChunkReadMode(TargetType) const override {
            return ChunkReadMode::SingleRow;
        }
    };
    const SingleRowStringColumn invalid(slot, field_meta, pin_requests);
    EXPECT_THROW(ColumnGetter<std::string_view>(
                     nullptr, invalid, GetterPinPolicy::Transient),
                 SegcoreError);
    EXPECT_TRUE(pin_requests->empty());

    auto column = std::make_shared<ScanCountingStringColumn>(
        std::move(slot), field_meta, pin_requests);

    const FixedVector<int32_t> offsets{3, 1, 1, 0};
    auto take = column->Take(
        nullptr,
        ColumnInterface::TakeOptions{
            ColumnInterface::OffsetView::From(
                offsets.data(), static_cast<int64_t>(offsets.size())),
            ColumnInterface::TargetType::StringView});
    ASSERT_NE(take, nullptr);
    ASSERT_EQ(take->Size(), 4);
    EXPECT_TRUE(pin_requests->empty());
    EXPECT_EQ(*take->Get<std::string_view>(0).value, "delta");
    EXPECT_EQ(*take->Get<std::string_view>(1).value, "beta");
    EXPECT_EQ(*take->Get<std::string_view>(2).value, "beta");
    EXPECT_EQ(*take->Get<std::string_view>(3).value, "alpha");
    ASSERT_EQ(pin_requests->size(), 1u);
    EXPECT_EQ(pin_requests->front(), (std::vector<int64_t>{0}));
}

TEST(ColumnInterfaceTest, TakeViewBatchesPreserveOrderAndPinPolicy) {
    for (const auto policy :
         {TakePinPolicy::CurrentCell, TakePinPolicy::Batch}) {
        const std::vector<std::string> values{
            "alpha", "beta", "gamma", "delta"};
        std::vector<std::vector<char>> buffers;
        buffers.push_back(BuildStringChunkBuffer({values[0], values[1]}));
        buffers.push_back(BuildStringChunkBuffer({values[2], values[3]}));
        std::vector<std::unique_ptr<Chunk>> chunks;
        for (auto& buffer : buffers) {
            chunks.push_back(std::make_unique<StringChunk>(
                2,
                buffer.data(),
                buffer.size(),
                false,
                std::make_shared<ChunkMmapGuard>(nullptr, 0, "")));
        }
        auto translator = std::make_unique<TestChunkTranslator>(
            std::vector<int64_t>{2, 2}, "take_view_batches", std::move(chunks));
        FieldMeta meta(FieldName("varchar"),
                       FieldId(kTestFieldId),
                       DataType::VARCHAR,
                       false,
                       std::nullopt);
        auto slot = cachinglayer::Manager::GetInstance().CreateCacheSlot<Chunk>(
            std::move(translator), nullptr);
        auto pins = std::make_shared<std::vector<std::vector<int64_t>>>();
        auto column = std::make_shared<ScanCountingStringColumn>(
            std::move(slot), meta, pins);
        const int64_t offsets[]{1, 1, 3, 2, 0};
        auto take = column->Take(nullptr,
                                 {OffsetView::From(offsets, 5),
                                  TargetType::StringView,
                                  nullptr,
                                  policy});
        TakeBatch batch;
        int64_t begin = 0;
        std::vector<int64_t> sizes;
        while (take->NextBatch(&batch)) {
            sizes.push_back(batch.size);
            EXPECT_FALSE(batch.validity);
            EXPECT_FALSE(batch.data_skipped);
            const auto* views = batch.values.data_as<std::string_view>();
            if (begin == 0) {
                column->ManualEvictCache();
            }
            for (int64_t i = 0; i < batch.size; ++i) {
                EXPECT_EQ(views[i], values[offsets[begin + i]]);
            }
            EXPECT_TRUE(column->CellsLoaded(offsets + begin, batch.size));
            begin += batch.size;
        }
        EXPECT_EQ(begin, 5);
        EXPECT_EQ(batch.size, 0);
        EXPECT_TRUE(batch.values.empty());
        EXPECT_FALSE(take->NextBatch(&batch));
        if (policy == TakePinPolicy::Batch) {
            EXPECT_EQ(sizes, (std::vector<int64_t>{5}));
            EXPECT_EQ(*pins, (std::vector<std::vector<int64_t>>{{0, 1}}));
        } else {
            EXPECT_EQ(sizes, (std::vector<int64_t>{2, 2, 1}));
            EXPECT_EQ(*pins,
                      (std::vector<std::vector<int64_t>>{{0}, {1}, {0}}));
        }
        // GetOwn is the whole request even after EOF, and survives eviction.
        const auto owned = take->GetOwn();
        take.reset();
        column->ManualEvictCache();
        for (int64_t i = 0; i < 5; ++i) {
            EXPECT_EQ(owned.values.data_as<std::string_view>()[i],
                      values[offsets[i]]);
        }
    }
}

TEST(ColumnInterfaceTest, GroupedTakePrefetchStartsAfterTheKnownViewRun) {
    auto fx = CreateNullableArrayColumn({{10}, {20}});
    std::vector<int32_t> offsets(600, 0);
    offsets[1] = 1;
    offsets[257] = -1;
    offsets.insert(offsets.end(), {3, 2, 0});
    TargetBitmap candidates(offsets.size(), true);
    candidates[257] = false;
    const auto mask = candidates.view();
    auto take =
        fx.column->Take(nullptr,
                        {OffsetView::From(offsets.data(), offsets.size()),
                         TargetType::ArrayView,
                         nullptr,
                         TakePinPolicy::CurrentCell,
                         &mask,
                         42});
    ASSERT_NE(take, nullptr);
    TakeBatch batch;
    int64_t begin = 0;
    for (const int64_t size : {600, 2, 1}) {
        ASSERT_TRUE(take->NextBatch(&batch));
        ASSERT_EQ(batch.size, size);
        ASSERT_TRUE(batch.validity);
        if (begin == 0) {
            ASSERT_TRUE(fx.fetched->WaitFor({0, 1}));
        }
        const auto* views = batch.values.data_as<ArrayView>();
        for (int64_t i = 0; i < size; ++i) {
            const auto offset = offsets[begin + i];
            ASSERT_EQ(batch.validity[i], offset == 0 || offset == 2);
            if (batch.validity[i]) {
                ASSERT_EQ(views[i].length(), 1);
                EXPECT_EQ(views[i].get_data_unchecked<int64_t>(0),
                          offset == 0 ? 10 : 20);
            }
        }
        begin += size;
    }
    EXPECT_FALSE(take->NextBatch(&batch));
}

TEST(ColumnInterfaceTest, TakeViewBatchesPreserveMaskSkipAndValidity) {
    for (const auto policy :
         {TakePinPolicy::CurrentCell, TakePinPolicy::Batch}) {
        // The unfiltered bulk ARRAY path must retain nullable rows and order.
        {
            auto fx = CreateNullableArrayColumn({{}, {20, 21}});
            const int32_t offsets[]{1, 0, 2, 3, 2, 0, 0};
            auto take = fx.column->Take(nullptr,
                                        {OffsetView::From(offsets, 7),
                                         TargetType::ArrayView,
                                         nullptr,
                                         policy});
            TakeBatch batch;
            int64_t begin = 0;
            while (take->NextBatch(&batch)) {
                // Input Cell runs are A,A / B,B,B / A,A; Batch joins
                // them without changing the order of NULL or duplicate rows.
                ASSERT_EQ(batch.size,
                          policy == TakePinPolicy::Batch ? 7
                          : begin == 2                   ? 3
                                                         : 2);
                ASSERT_LE(batch.size, 7 - begin);
                ASSERT_TRUE(batch.validity);
                const auto* views = batch.values.data_as<ArrayView>();
                for (int64_t i = 0; i < batch.size; ++i) {
                    const auto row = offsets[begin + i];
                    ASSERT_EQ(batch.validity[i], row % 2 == 0);
                    if (row == 2) {
                        ASSERT_EQ(views[i].length(), 2);
                        EXPECT_EQ(views[i].get_data_unchecked<int64_t>(0), 20);
                        EXPECT_EQ(views[i].get_data_unchecked<int64_t>(1), 21);
                    } else if (row == 0) {
                        EXPECT_EQ(views[i].length(), 0);
                    }
                }
                begin += batch.size;
            }
            EXPECT_EQ(begin, 7);
        }
        for (const auto source :
             {detail::ColumnFilter::MetricsSource::PreloadedStatistics,
              detail::ColumnFilter::MetricsSource::LoadedPayload}) {
            auto fx = CreateNullableArrayColumn({{}, {}});
            const int64_t offsets[]{-1, 0, 1, 2, 3, 0, -1};
            TargetBitmap mask(7, true);
            mask[0] = mask[6] = false;
            const auto mask_view = mask.view();
            auto filter = std::make_shared<const detail::ColumnFilter>(
                source, [](int64_t cell) { return cell == 1; });
            auto take = fx.column->Take(nullptr,
                                        {OffsetView::From(offsets, 7),
                                         TargetType::ArrayView,
                                         filter,
                                         policy,
                                         &mask_view});
            TakeBatch batch;
            int64_t begin = 0;
            while (take->NextBatch(&batch)) {
                ASSERT_GT(batch.size, 0);
                const auto* views = batch.values.data_as<ArrayView>();
                for (int64_t i = 0; i < batch.size; ++i) {
                    const auto position = begin + i;
                    if (!mask[position])
                        continue;
                    EXPECT_EQ(batch.validity[i], offsets[position] % 2 == 0);
                    EXPECT_EQ(batch.data_skipped[i], offsets[position] >= 2);
                    if (batch.validity[i] && !batch.data_skipped[i]) {
                        EXPECT_EQ(views[i].length(), 0);
                    }
                }
                begin += batch.size;
            }
            EXPECT_EQ(begin, 7);
            EXPECT_EQ(fx.fetched->Snapshot(),
                      (std::set<cachinglayer::cid_t>{0, 1}));

            take.reset();
            mask.reset();
            auto excluded = fx.column->Take(nullptr,
                                            {OffsetView::From(offsets, 7),
                                             TargetType::ArrayView,
                                             filter,
                                             policy,
                                             &mask_view});
            ASSERT_TRUE(excluded->NextBatch(&batch));
            EXPECT_EQ(batch.size, 7);
            EXPECT_FALSE(excluded->NextBatch(&batch));
            auto empty = fx.column->Take(nullptr,
                                         {OffsetView::From(offsets, 0),
                                          TargetType::ArrayView,
                                          nullptr,
                                          policy});
            EXPECT_FALSE(empty->NextBatch(&batch));
        }
    }
    auto wrong = CreateNullableArrayColumn({{}, {}}, true);
    const int64_t offsets[]{0, 2};
    auto take = wrong.column->Take(
        nullptr, {OffsetView::From(offsets, 2), TargetType::ArrayView});
    TakeBatch batch;
    ASSERT_TRUE(take->NextBatch(&batch));
    EXPECT_THROW(take->NextBatch(&batch), SegcoreError);
}

TEST(ColumnInterfaceTest, MaterializedViewDataScanUsesWindowBounds) {
    const std::vector<std::string> values{
        "alpha", "beta", "gamma", "delta", "epsilon"};
    auto buffer = BuildStringChunkBuffer(values);
    auto guard = std::make_shared<ChunkMmapGuard>(nullptr, 0, "");
    std::vector<std::unique_ptr<Chunk>> chunks;
    chunks.push_back(
        std::make_unique<StringChunk>(static_cast<int32_t>(values.size()),
                                      buffer.data(),
                                      buffer.size(),
                                      /*nullable=*/false,
                                      std::move(guard)));
    auto translator = std::make_unique<TestChunkTranslator>(
        std::vector<int64_t>{static_cast<int64_t>(values.size())},
        "bounded_varchar_scan",
        std::move(chunks));
    FieldMeta field_meta(FieldName("varchar"),
                         FieldId(kTestFieldId),
                         DataType::VARCHAR,
                         /*nullable=*/false,
                         std::nullopt);
    auto slot = cachinglayer::Manager::GetInstance().CreateCacheSlot<Chunk>(
        std::move(translator), nullptr);
    auto pin_requests = std::make_shared<std::vector<std::vector<int64_t>>>();
    auto column = std::make_shared<ScanCountingStringColumn>(
        std::move(slot), field_meta, pin_requests);

    constexpr int64_t kMaxBatchRows = 2;
    auto cursor = column->Scan(nullptr,
                               ColumnInterface::ScanOptions::ForData(
                                   0, ColumnInterface::TargetType::StringView));
    ASSERT_NE(cursor, nullptr);
    EXPECT_TRUE(pin_requests->empty());

    std::vector<std::string> scanned;
    std::vector<int64_t> batch_starts;
    std::vector<int64_t> batch_sizes;
    ColumnInterface::ScanBatch batch;
    for (int64_t start = 0; start < static_cast<int64_t>(values.size());
         start += kMaxBatchRows) {
        const auto length = std::min<int64_t>(
            kMaxBatchRows, static_cast<int64_t>(values.size()) - start);
        ASSERT_TRUE(cursor->Next(
            length, ColumnInterface::ScanReadMode::DataAndValidity, &batch));
        batch_starts.emplace_back(batch.row_id_start);
        batch_sizes.emplace_back(batch.size);
        EXPECT_LE(batch.size, kMaxBatchRows);
        const auto* batch_values = batch.values.data_as<std::string_view>();
        for (int64_t i = 0; i < batch.size; ++i) {
            scanned.emplace_back(batch_values[i]);
        }
    }

    EXPECT_EQ(batch_starts, (std::vector<int64_t>{0, 2, 4}));
    EXPECT_EQ(batch_sizes, (std::vector<int64_t>{2, 2, 1}));
    EXPECT_EQ(scanned, values);
    EXPECT_EQ(pin_requests->size(), 3u);
    cursor.reset();
    const int64_t last_offset[]{4};
    column->ManualEvictCache();
    EXPECT_TRUE(column->CellsLoaded(last_offset, 1));
    EXPECT_EQ(batch.values.data_as<std::string_view>()[0], "epsilon");
    auto pin_owner = batch.owner;
    batch = {};
    column->ManualEvictCache();
    EXPECT_TRUE(column->CellsLoaded(last_offset, 1));
    pin_owner.reset();
    column->ManualEvictCache();
    EXPECT_FALSE(column->CellsLoaded(last_offset, 1));
}

}  // namespace milvus
