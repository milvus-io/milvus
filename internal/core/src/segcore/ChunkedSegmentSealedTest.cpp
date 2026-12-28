// Copyright (C) 2019-2020 Zilliz. All rights reserved.
//
// Licensed under the Apache License, Version 2.0 (the "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software distributed under the License
// is distributed on an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express
// or implied. See the License for the specific language governing permissions and limitations under the License

#include <fmt/core.h>
#include <folly/CancellationToken.h>
#include <folly/FBVector.h>
#include <folly/ScopeGuard.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>
#include <algorithm>
#include <array>
#include <chrono>
#include <cstdint>
#include <filesystem>
#include <functional>
#include <future>
#include <iosfwd>
#include <map>
#include <memory>
#include <new>
#include <numeric>
#include <optional>
#include <set>
#include <string>
#include <type_traits>
#include <unordered_map>
#include <unordered_set>
#include <utility>
#include <vector>
#include <unistd.h>

#include "NamedType/named_type_impl.hpp"
#include "NamedType/underlying_functionalities.hpp"
#include "arrow/api.h"
#include "arrow/filesystem/localfs.h"
#include "bitset/bitset.h"
#include "bitset/detail/element_vectorized.h"
#include "cachinglayer/CacheSlot.h"
#include "cachinglayer/Manager.h"
#include "cachinglayer/Translator.h"
#include "common/BitsetView.h"
#include "common/Chunk.h"
#include "common/Consts.h"
#include "common/FieldData.h"
#include "common/FieldDataInterface.h"
#include "common/FieldMeta.h"
#include "common/IndexMeta.h"
#include "common/OffsetMapping.h"
#include "common/OpContext.h"
#include "common/QueryInfo.h"
#include "common/QueryResult.h"
#include "common/Schema.h"
#include "common/Span.h"
#include "common/Types.h"
#include "common/TypesPlanPb.h"
#include "common/Utils.h"
#include "common/protobuf_utils.h"
#include "exec/QueryContext.h"
#include "exec/expression/Expr.h"
#include "exec/expression/ExprBatchTestUtils.h"
#include "expr/ITypeExpr.h"
#include "filemanager/InputStream.h"
#include "futures/future_c.h"
#include "gtest/gtest.h"
#include "segcore/test_utils/ConsumerIndexTestUtils.h"
#include "index/Meta.h"
#include "knowhere/comp/index_param.h"
#include "knowhere/config.h"
#include "milvus-storage/common/config.h"
#include "milvus-storage/ffi_c.h"
#include "milvus-storage/format/vortex/vortex_writer.h"
#include "milvus-storage/properties.h"
#include "mmap/ChunkedColumn.h"
#include "mmap/VortexColumn.h"
#include "mmap/VortexColumnGroup.h"
#include "pb/plan.pb.h"
#include "pb/schema.pb.h"
#include "plan/PlanNode.h"
#include "query/ExecPlanNodeVisitor.h"
#include "query/PlanImpl.h"
#include "query/SearchOnSealed.h"
#include "segcore/ChunkedSegmentSealedImpl.h"
#include "segcore/Collection.h"
#include "segcore/segment_c.h"
#include "segcore/SegcoreConfig.h"
#include "segcore/SegmentResourceEstimator.h"
#include "segcore/SegmentSealed.h"
#include "segcore/Types.h"
#include "segcore/Utils.h"
#include "segcore/storagev1translator/ChunkTranslator.h"
#include "storage/FileManager.h"
#include "storage/RemoteChunkManagerSingleton.h"
#include "storage/Types.h"
#include "test_utils/DataGen.h"
#include "test_utils/cachinglayer_test_utils.h"
#include "test_utils/storage_test_utils.h"

struct DeferRelease {
    using functype = std::function<void()>;
    void
    AddDefer(const functype& closure) {
        closures.push_back(closure);
    }

    ~DeferRelease() {
        for (auto& closure : closures) {
            closure();
        }
    }

    std::vector<functype> closures;
};

using namespace milvus;

namespace {

class ScopedRejectRemoteVectorOutput {
 public:
    explicit ScopedRejectRemoteVectorOutput(bool enabled)
        : old_value_(segcore::SegcoreConfig::default_config()
                         .get_reject_remote_vector_output()) {
        segcore::SegcoreConfig::default_config()
            .set_reject_remote_vector_output(enabled);
    }

    ~ScopedRejectRemoteVectorOutput() {
        segcore::SegcoreConfig::default_config()
            .set_reject_remote_vector_output(old_value_);
    }

 private:
    bool old_value_;
};

SearchResult
MakeSearchResult(std::vector<int64_t> offsets) {
    SearchResult result;
    result.seg_offsets_ = std::move(offsets);
    result.distances_.resize(result.seg_offsets_.size(), 0.0F);
    return result;
}

struct NullableVectorArrayRow {
    bool valid = true;
    std::vector<float> values;
};

std::vector<char>
BuildNullableVectorArrayChunkBuffer(
    int64_t dim, const std::vector<NullableVectorArrayRow>& rows) {
    const auto row_count = static_cast<int64_t>(rows.size());
    const auto bitmap_bytes = (row_count + 7) / 8;
    const auto header_bytes = sizeof(uint32_t) * (row_count * 2 + 1);
    const auto payload_offset =
        static_cast<uint32_t>(bitmap_bytes + header_bytes);
    const auto vector_bytes = static_cast<uint32_t>(dim * sizeof(float));

    size_t payload_values = 0;
    for (const auto& row : rows) {
        AssertInfo(row.valid || row.values.empty(),
                   "null vector-array row must not carry payload");
        AssertInfo(row.values.size() % dim == 0,
                   "vector-array row payload is not aligned to dim");
        payload_values += row.values.size();
    }

    std::vector<char> buffer(bitmap_bytes + header_bytes +
                                 payload_values * sizeof(float) +
                                 MMAP_ARRAY_PADDING,
                             0);
    std::vector<uint32_t> header(static_cast<size_t>(row_count * 2 + 1));

    auto payload_cursor = payload_offset;
    auto* payload = buffer.data() + payload_offset;
    for (int64_t i = 0; i < row_count; ++i) {
        const auto& row = rows[i];
        if (row.valid) {
            buffer[i >> 3] |= 1U << (i & 0x07);
        }
        header[i * 2] = payload_cursor;
        header[i * 2 + 1] = static_cast<uint32_t>(row.values.size() / dim);
        if (!row.values.empty()) {
            const auto payload_bytes = row.values.size() * sizeof(float);
            memcpy(payload, row.values.data(), payload_bytes);
            payload += payload_bytes;
            payload_cursor +=
                static_cast<uint32_t>(row.values.size() / dim) * vector_bytes;
        }
    }
    header[row_count * 2] = payload_cursor;
    memcpy(buffer.data() + bitmap_bytes,
           header.data(),
           header.size() * sizeof(uint32_t));
    return buffer;
}

struct OffsetsPreparationProbe {
    enum class Failure { None, Read, Cancel, Allocation };
    Failure failure = Failure::None;
    int calls = 0;
    int validity_read_calls = 0;
};

class ProbedVectorArrayColumn : public ChunkedVectorArrayColumn {
 public:
    ProbedVectorArrayColumn(
        std::shared_ptr<cachinglayer::CacheSlot<Chunk>> slot,
        const FieldMeta& meta,
        std::shared_ptr<OffsetsPreparationProbe> probe)
        : ChunkedVectorArrayColumn(std::move(slot), meta),
          probe_(std::move(probe)) {
    }

    void
    Prepare(OpContext*) const override {
        ++probe_->calls;
        switch (probe_->failure) {
            case OffsetsPreparationProbe::Failure::Read:
                ThrowInfo(FileReadFailed, "injected offsets load failure");
            case OffsetsPreparationProbe::Failure::Cancel:
                ThrowInfo(FollyCancel, "injected offsets load cancellation");
            case OffsetsPreparationProbe::Failure::Allocation:
                throw std::bad_alloc();
            case OffsetsPreparationProbe::Failure::None:
                return;
        }
    }

    void
    BulkIsValid(OpContext* op_ctx,
                std::function<void(bool, size_t)> fn,
                const int64_t* offsets = nullptr,
                int64_t count = 0) const override {
        ++probe_->validity_read_calls;
        ChunkedVectorArrayColumn::BulkIsValid(
            op_ctx, std::move(fn), offsets, count);
    }

    ScanResult
    Scan(OpContext* op_ctx, const ScanOptions& options) const override {
        ++probe_->validity_read_calls;
        return ChunkedVectorArrayColumn::Scan(op_ctx, options);
    }

    TakeResultPtr
    Take(OpContext* op_ctx, TakeOptions options) const override {
        ++probe_->validity_read_calls;
        return ChunkedVectorArrayColumn::Take(op_ctx, std::move(options));
    }

 private:
    std::shared_ptr<OffsetsPreparationProbe> probe_;
};

std::shared_ptr<ChunkStorage>
BuildNullableVectorArrayColumn(
    const FieldMeta& field_meta,
    int64_t dim,
    const std::vector<std::vector<NullableVectorArrayRow>>& chunk_rows,
    std::vector<std::vector<char>>& buffers,
    std::shared_ptr<OffsetsPreparationProbe> probe = nullptr) {
    std::vector<std::unique_ptr<Chunk>> chunks;
    std::vector<int64_t> rows_per_chunk;
    chunks.reserve(chunk_rows.size());
    rows_per_chunk.reserve(chunk_rows.size());
    buffers.reserve(chunk_rows.size());

    for (const auto& rows : chunk_rows) {
        buffers.emplace_back(BuildNullableVectorArrayChunkBuffer(dim, rows));
        rows_per_chunk.push_back(static_cast<int64_t>(rows.size()));
        auto chunk_mmap_guard =
            std::make_shared<ChunkMmapGuard>(nullptr, 0, "");
        chunks.emplace_back(std::make_unique<VectorArrayChunk>(
            dim,
            static_cast<int32_t>(rows.size()),
            buffers.back().data(),
            buffers.back().size(),
            field_meta.get_element_type(),
            chunk_mmap_guard,
            true));
    }

    auto translator = std::make_unique<TestChunkTranslator>(
        rows_per_chunk, "", std::move(chunks));
    auto slot =
        cachinglayer::Manager::GetInstance().CreateCacheSlot<milvus::Chunk>(
            std::move(translator), nullptr);
    if (probe) {
        return std::make_shared<ProbedVectorArrayColumn>(
            std::move(slot), field_meta, std::move(probe));
    }
    return MakeChunkedColumnBase(
        DataType::VECTOR_ARRAY, std::move(slot), field_meta);
}

segcore::SegmentSealedUPtr
CreateColdVectorOutputSegment(const SchemaPtr& schema,
                              const FieldId& vector_field_id,
                              int64_t row_count) {
    auto dataset = segcore::DataGen(schema, row_count);
    auto cm = milvus::storage::RemoteChunkManagerSingleton::GetInstance()
                  .GetRemoteChunkManager();
    auto load_info = PrepareInsertBinlog(
        kCollectionID, kPartitionID, kSegmentID, dataset, cm);
    load_info.field_infos.at(vector_field_id.get()).warmup_policy = "disable";

    auto segment = segcore::CreateSealedSegment(schema);
    segment->LoadFieldData(load_info);
    return segment;
}

}  // namespace

TEST(test_chunk_segment, TestSearchOnSealed) {
    int dim = 16;
    int chunk_num = 3;
    int chunk_size = 100;

    DeferRelease defer;

    int total_row_count = chunk_num * chunk_size;
    int bitset_size = (total_row_count + 7) / 8;

    auto schema = std::make_shared<Schema>();
    auto fakevec_id = schema->AddDebugField(
        "fakevec", DataType::VECTOR_FLOAT, dim, knowhere::metric::COSINE);

    auto field_meta = schema->operator[](fakevec_id);

    std::vector<std::unique_ptr<Chunk>> chunks;
    std::vector<int64_t> num_rows_per_chunk;
    for (int i = 0; i < chunk_num; i++) {
        num_rows_per_chunk.push_back(chunk_size);
        auto dataset = segcore::DataGen(schema, chunk_size);
        auto data = dataset.get_col<float>(fakevec_id);
        auto buf_size = 4 * data.size();

        char* buf = new char[buf_size];
        defer.AddDefer([buf]() { delete[] buf; });
        memcpy(buf, data.data(), 4 * data.size());

        auto chunk_mmap_guard =
            std::make_shared<ChunkMmapGuard>(nullptr, 0, "");
        chunks.emplace_back(std::make_unique<FixedWidthChunk>(
            chunk_size, dim, buf, buf_size, 4, false, chunk_mmap_guard));
    }

    auto translator = std::make_unique<TestChunkTranslator>(
        num_rows_per_chunk, "", std::move(chunks));
    auto slot =
        cachinglayer::Manager::GetInstance().CreateCacheSlot<milvus::Chunk>(
            std::move(translator), nullptr);
    auto column = std::make_shared<ChunkedColumn>(std::move(slot), field_meta);

    SearchInfo search_info;
    auto search_conf = knowhere::Json{
        {knowhere::meta::METRIC_TYPE, knowhere::metric::COSINE},
    };
    search_info.search_params_ = search_conf;
    search_info.field_id_ = fakevec_id;
    search_info.metric_type_ = knowhere::metric::COSINE;
    // expect to return all rows
    search_info.topk_ = total_row_count;

    uint8_t* bitset_data = new uint8_t[bitset_size];
    defer.AddDefer([bitset_data]() { delete[] bitset_data; });
    std::fill(bitset_data, bitset_data + bitset_size, 0);
    BitsetView bv(bitset_data, total_row_count);

    auto query_ds = segcore::DataGen(schema, 1);
    auto col_query_data = query_ds.get_col<float>(fakevec_id);
    auto query_data = col_query_data.data();
    auto index_info = std::map<std::string, std::string>{};
    SearchResult search_result;
    milvus::OpContext op_context;
    query::SearchOnSealedColumn(*schema,
                                column.get(),
                                search_info,
                                index_info,
                                query_data,
                                nullptr,
                                1,
                                total_row_count,
                                bv,
                                &op_context,
                                search_result);

    std::set<int64_t> offsets;
    for (auto& offset : search_result.seg_offsets_) {
        if (offset != -1) {
            offsets.insert(offset);
        }
    }
    // check all rows are returned
    ASSERT_EQ(total_row_count, offsets.size());
    for (int i = 0; i < total_row_count; i++) {
        ASSERT_TRUE(offsets.find(i) != offsets.end());
    }

    // test with group by
    search_info.group_by_field_ids_ = {fakevec_id};
    std::fill(bitset_data, bitset_data + bitset_size, 0);
    query::SearchOnSealedColumn(*schema,
                                column.get(),
                                search_info,
                                index_info,
                                query_data,
                                nullptr,
                                1,
                                total_row_count,
                                bv,
                                &op_context,
                                search_result);

    ASSERT_EQ(1, search_result.vector_iterators_->size());

    auto iter = search_result.vector_iterators_->at(0);
    // collect all offsets
    offsets.clear();
    while (iter->HasNext()) {
        auto [offset, distance] = iter->Next().value();
        offsets.insert(offset);
    }

    ASSERT_EQ(total_row_count, offsets.size());
    for (int i = 0; i < total_row_count; i++) {
        ASSERT_TRUE(offsets.find(i) != offsets.end());
    }
}

TEST(test_chunk_segment, RejectRemoteVectorOutputFailsWhenVectorCellsAreCold) {
    constexpr int64_t row_count = 16;
    constexpr int64_t dim = 4;
    auto schema = std::make_shared<Schema>();
    auto pk_id = schema->AddDebugField("pk", DataType::INT64);
    auto vector_id = schema->AddDebugField(
        "vec", DataType::VECTOR_FLOAT, dim, knowhere::metric::L2);
    schema->set_primary_field_id(pk_id);

    auto segment = CreateColdVectorOutputSegment(schema, vector_id, row_count);
    auto* chunked =
        dynamic_cast<segcore::ChunkedSegmentSealedImpl*>(segment.get());
    ASSERT_NE(chunked, nullptr);

    query::Plan plan(schema);
    plan.target_entries_ = {vector_id};
    auto result = MakeSearchResult({0, 3, 7});

    ScopedRejectRemoteVectorOutput scoped_config(true);

    try {
        chunked->TestFillTargetEntry(&plan, result);
        FAIL() << "expected cold vector output to be rejected";
    } catch (const SegcoreError& err) {
        EXPECT_EQ(err.get_error_code(), RetrieveError);
        EXPECT_NE(std::string(err.what()).find("vector field"),
                  std::string::npos);
    }
}

TEST(test_chunk_segment,
     RejectRemoteVectorOutputFailsForRetrieveWhenVectorCellsAreCold) {
    constexpr int64_t row_count = 16;
    constexpr int64_t dim = 4;
    auto schema = std::make_shared<Schema>();
    auto pk_id = schema->AddDebugField("pk", DataType::INT64);
    auto vector_id = schema->AddDebugField(
        "vec", DataType::VECTOR_FLOAT, dim, knowhere::metric::L2);
    schema->set_primary_field_id(pk_id);

    auto segment = CreateColdVectorOutputSegment(schema, vector_id, row_count);
    auto* chunked =
        dynamic_cast<segcore::ChunkedSegmentSealedImpl*>(segment.get());
    ASSERT_NE(chunked, nullptr);

    query::RetrievePlan plan(schema);
    plan.field_ids_ = {vector_id};
    const int64_t offsets[] = {0, 3, 7};

    ScopedRejectRemoteVectorOutput scoped_config(true);

    try {
        auto results = chunked->Retrieve(
            nullptr,
            &plan,
            offsets,
            static_cast<int64_t>(sizeof(offsets) / sizeof(offsets[0])),
            folly::CancellationToken());
        (void)results;
        FAIL() << "expected cold vector output to be rejected";
    } catch (const SegcoreError& err) {
        EXPECT_EQ(err.get_error_code(), RetrieveError);
        EXPECT_NE(std::string(err.what()).find("vector field"),
                  std::string::npos);
    }
}

TEST(test_chunk_segment,
     RejectRemoteVectorOutputAllowsScalarAndDisabledConfig) {
    constexpr int64_t row_count = 16;
    constexpr int64_t dim = 4;
    auto schema = std::make_shared<Schema>();
    auto pk_id = schema->AddDebugField("pk", DataType::INT64);
    auto scalar_id = schema->AddDebugField("scalar", DataType::INT64);
    auto vector_id = schema->AddDebugField(
        "vec", DataType::VECTOR_FLOAT, dim, knowhere::metric::L2);
    schema->set_primary_field_id(pk_id);

    {
        auto segment =
            CreateColdVectorOutputSegment(schema, vector_id, row_count);
        auto* chunked =
            dynamic_cast<segcore::ChunkedSegmentSealedImpl*>(segment.get());
        ASSERT_NE(chunked, nullptr);

        query::Plan scalar_plan(schema);
        scalar_plan.target_entries_ = {scalar_id};
        auto scalar_result = MakeSearchResult({1, 2, 5});

        ScopedRejectRemoteVectorOutput scoped_config(true);
        ASSERT_NO_THROW(
            chunked->TestFillTargetEntry(&scalar_plan, scalar_result));
        ASSERT_EQ(scalar_result.output_fields_data_.count(scalar_id), 1);
    }

    {
        auto segment =
            CreateColdVectorOutputSegment(schema, vector_id, row_count);
        auto* chunked =
            dynamic_cast<segcore::ChunkedSegmentSealedImpl*>(segment.get());
        ASSERT_NE(chunked, nullptr);

        query::Plan vector_plan(schema);
        vector_plan.target_entries_ = {vector_id};
        auto vector_result = MakeSearchResult({1, 2, 5});

        ScopedRejectRemoteVectorOutput scoped_config(false);
        ASSERT_NO_THROW(
            chunked->TestFillTargetEntry(&vector_plan, vector_result));
        ASSERT_EQ(vector_result.output_fields_data_.count(vector_id), 1);
    }
}

// The result-fill phase must produce identical output whether it reads through
// the request-pinned snapshot (SearchResult::read_snapshot_) or the per-call
// segment fallback. This covers FillTargetEntry -> TryTakeForSearch /
// bulk_subscript_from_state reusing the pinned published state instead of
// re-capturing it per output field.
TEST(test_chunk_segment, PinnedFillTargetEntryMatchesUnpinned) {
    constexpr int64_t row_count = 16;
    constexpr int64_t dim = 4;
    auto schema = std::make_shared<Schema>();
    auto pk_id = schema->AddDebugField("pk", DataType::INT64);
    auto scalar_id = schema->AddDebugField("scalar", DataType::INT64);
    auto vector_id = schema->AddDebugField(
        "vec", DataType::VECTOR_FLOAT, dim, knowhere::metric::L2);
    schema->set_primary_field_id(pk_id);

    auto segment = CreateColdVectorOutputSegment(schema, vector_id, row_count);
    auto* chunked =
        dynamic_cast<segcore::ChunkedSegmentSealedImpl*>(segment.get());
    ASSERT_NE(chunked, nullptr);

    auto snapshot = chunked->CaptureReadSnapshot();
    ASSERT_NE(snapshot, nullptr);
    // The type-erased bridge must rebind the sealed snapshot to the concrete
    // published state, and reject null / non-sealed inputs.
    auto state = segcore::ChunkedSegmentSealedImpl::ToPublishedState(snapshot);
    ASSERT_NE(state, nullptr);
    ASSERT_EQ(segcore::ChunkedSegmentSealedImpl::ToPublishedState(nullptr),
              nullptr);

    query::Plan plan(schema);
    plan.target_entries_ = {pk_id, scalar_id, vector_id};

    auto pinned = MakeSearchResult({0, 3, 7, 11});
    pinned.read_snapshot_ = snapshot;
    auto unpinned = MakeSearchResult({0, 3, 7, 11});

    // Vector field is cold in CreateColdVectorOutputSegment; disable the
    // reject-remote-vector-output gate so both paths exercise the same fill.
    ScopedRejectRemoteVectorOutput scoped_config(false);
    ASSERT_NO_THROW(chunked->TestFillTargetEntry(&plan, pinned));
    ASSERT_NO_THROW(chunked->TestFillTargetEntry(&plan, unpinned));

    for (auto field_id : plan.target_entries_) {
        ASSERT_EQ(pinned.output_fields_data_.count(field_id), 1);
        ASSERT_EQ(unpinned.output_fields_data_.count(field_id), 1);
        EXPECT_EQ(
            pinned.output_fields_data_.at(field_id)->SerializeAsString(),
            unpinned.output_fields_data_.at(field_id)->SerializeAsString())
            << "field " << field_id.get();
    }
    EXPECT_EQ(pinned.search_storage_cost_.scanned_total_bytes,
              unpinned.search_storage_cost_.scanned_total_bytes);
}

namespace {

template <typename T>
void
CheckProjectIndexOnly(DataType type,
                      const std::array<T, 5>& values,
                      bool nullable,
                      bool all_null = false) {
    auto schema = std::make_shared<Schema>();
    auto pk = schema->AddDebugField("pk", DataType::INT64);
    auto field = schema->AddDebugField("value", type, nullable);
    auto vec = schema->AddDebugField(
        "vec", DataType::VECTOR_FLOAT, 4, knowhere::metric::L2);
    schema->set_primary_field_id(pk);
    auto segment = CreateColdVectorOutputSegment(schema, vec, values.size());
    auto* sealed =
        dynamic_cast<segcore::ChunkedSegmentSealedImpl*>(segment.get());
    ASSERT_NE(sealed, nullptr);
    std::array<bool, 5> valid{true, false, true, true, false};
    if (all_null) {
        valid.fill(false);
    }
    auto opened =
        test::consumer::BuildScalarReader(field,
                                          type,
                                          "STL_SORT",
                                          values.size(),
                                          values.data(),
                                          nullable ? valid.data() : nullptr);
    auto info =
        test::consumer::MakeLoadIndexInfo(std::move(opened), type, field.get());
    info.load_resource_request.reset();
    segment->LoadIndex(info);
    ASSERT_TRUE(sealed->IndexHasRawData(field));
    segment->DropFieldData(field);
    ASSERT_FALSE(segment->HasFieldData(field));

    const int64_t offsets[] = {3, 1, 3, 0, 4};
    TargetBitmap validity(5, true);
    auto output = segcore::bulk_script_field_data(
        nullptr, field, type, offsets, 5, segment.get(), validity);
    ASSERT_EQ(output->Length(), 5);
    const auto* data = static_cast<const T*>(output->Data());
    for (int64_t i = 0; i < 5; ++i) {
        auto is_valid = !nullable || valid[offsets[i]];
        EXPECT_EQ(validity[i], is_valid);
        if (is_valid) {
            EXPECT_EQ(data[i], values[offsets[i]]);
        }
    }
    TargetBitmap empty_validity(0);
    auto empty = segcore::bulk_script_field_data(
        nullptr, field, type, nullptr, 0, segment.get(), empty_validity);
    EXPECT_EQ(empty->Length(), 0);
    if constexpr (std::is_same_v<T, int8_t> || std::is_same_v<T, int16_t>) {
        std::array<int32_t, 7> widened;
        widened.fill(123456789);
        segment->bulk_subscript(nullptr,
                                field,
                                type,
                                offsets,
                                5,
                                widened.data() + 1,
                                validity,
                                false);
        EXPECT_EQ(widened.front(), 123456789);
        EXPECT_EQ(widened.back(), 123456789);
        for (int64_t i = 0; i < 5; ++i) {
            bool is_valid = !nullable || valid[offsets[i]];
            EXPECT_EQ(validity[i], is_valid);
            if (is_valid) {
                EXPECT_EQ(widened[i + 1], values[offsets[i]]);
            }
        }
    }
}

}  // namespace

TEST(test_chunk_segment, ProjectBulkIndexOnly) {
    for (int mode : {0, 1, 2}) {
        bool nullable = mode != 0;
        bool all_null = mode == 2;
        CheckProjectIndexOnly<bool>(DataType::BOOL,
                                    {true, false, true, false, true},
                                    nullable,
                                    all_null);
        CheckProjectIndexOnly<int8_t>(
            DataType::INT8, {-128, -1, 0, 127, 3}, nullable, all_null);
        CheckProjectIndexOnly<int16_t>(
            DataType::INT16, {-32768, -1, 0, 32767, 3}, nullable, all_null);
        CheckProjectIndexOnly<int32_t>(
            DataType::INT32, {-300000, -1, 0, 300000, 3}, nullable, all_null);
        CheckProjectIndexOnly<int64_t>(DataType::INT64,
                                       {-9000000000, -1, 0, 9000000000, 3},
                                       nullable,
                                       all_null);
        CheckProjectIndexOnly<int64_t>(DataType::TIMESTAMPTZ,
                                       {100, 200, 300, 400, 500},
                                       nullable,
                                       all_null);
        CheckProjectIndexOnly<float>(
            DataType::FLOAT, {-3.5, -1, 0, 3.5, 3}, nullable, all_null);
        CheckProjectIndexOnly<double>(
            DataType::DOUBLE, {-3.5, -1, 0, 3.5, 3}, nullable, all_null);
        CheckProjectIndexOnly<std::string>(DataType::VARCHAR,
                                           {"",
                                            "short",
                                            "unused",
                                            std::string(256, 'x'),
                                            std::string("a\0b", 3)},
                                           nullable,
                                           all_null);
    }
}

TEST(test_chunk_segment, ProjectBulkUsesQuerySnapshot) {
    for (bool index_backed : {false, true}) {
        constexpr int64_t rows = 8;
        auto schema = std::make_shared<Schema>();
        auto pk = schema->AddDebugField("pk", DataType::INT64);
        auto field = schema->AddDebugField("value", DataType::INT64, true);
        auto vec = schema->AddDebugField(
            "vec", DataType::VECTOR_FLOAT, 4, knowhere::metric::L2);
        schema->set_primary_field_id(pk);
        auto segment = CreateColdVectorOutputSegment(schema, vec, rows);
        std::array<int64_t, rows> offsets;
        std::iota(offsets.begin(), offsets.end(), 0);
        auto expected =
            segment->bulk_subscript(nullptr, field, offsets.data(), rows);
        auto validity = GetFieldDataRowValidData(*expected);
        auto make_index = [&](const int64_t* values) {
            auto opened = test::consumer::BuildScalarReader(field,
                                                            DataType::INT64,
                                                            "STL_SORT",
                                                            rows,
                                                            values,
                                                            validity.data());
            auto info = test::consumer::MakeLoadIndexInfo(
                std::move(opened), DataType::INT64, field.get());
            info.load_resource_request.reset();
            return info;
        };
        int64_t index_id = 0;
        if (index_backed) {
            auto info =
                make_index(expected->scalars().long_data().data().data());
            index_id = info.index_id;
            segment->LoadIndex(info);
            segment->DropFieldData(field);
        }
        auto snapshot = segment->CaptureReadSnapshot();
        // Replay an old view explicitly; normal QN requests hold a read lease
        // that prevents publication while they execute.
        if (index_backed) {
            std::array<int64_t, rows> replacement;
            replacement.fill(987654321);
            auto info = make_index(replacement.data());
            info.index_id = index_id;
            auto* sealed =
                dynamic_cast<segcore::ChunkedSegmentSealedImpl*>(segment.get());
            ASSERT_NE(sealed, nullptr);
            sealed->TestLoadIndex(info, true, nullptr);
            auto latest =
                segment->bulk_subscript(nullptr, field, offsets.data(), rows);
            for (int64_t i = 0; i < rows; ++i) {
                if (validity[i]) {
                    EXPECT_EQ(latest->scalars().long_data().data(i),
                              replacement[i]);
                }
            }
        } else {
            segment->DropFieldData(field);
        }
        ASSERT_FALSE(segment->HasFieldData(field));

        auto context = std::make_shared<exec::QueryContext>(
            "project_snapshot",
            segment.get(),
            rows,
            MAX_TIMESTAMP,
            0,
            0,
            query::PlanOptions{false},
            std::make_shared<exec::QueryConfig>());
        OpContext op_context;
        context->set_op_context(&op_context);
        context->set_read_schema(schema);
        context->set_read_snapshot(snapshot);
        auto mvcc = std::make_shared<plan::MvccNode>(
            "snapshot_mvcc", std::vector<plan::PlanNodePtr>{});
        auto project = std::make_shared<plan::ProjectNode>(
            "snapshot_project",
            std::vector<FieldId>{field},
            std::vector<std::string>{"value"},
            std::vector<DataType>{DataType::INT64},
            std::vector<plan::PlanNodePtr>{mvcc});
        auto fragment = plan::PlanFragment(project);
        auto output =
            query::ExecPlanNodeVisitor::ExecuteTask(fragment, context);
        ASSERT_NE(output, nullptr);
        ASSERT_EQ(output->size(), rows);
        auto column = std::dynamic_pointer_cast<ColumnVector>(output->child(0));
        ASSERT_NE(column, nullptr);
        auto expected_validity = GetFieldDataRowValidData(*expected);
        for (int64_t i = 0; i < rows; ++i) {
            ASSERT_EQ(column->ValidAt(i), expected_validity[i]);
            if (expected_validity[i]) {
                EXPECT_EQ(column->ValueAt<int64_t>(i),
                          expected->scalars().long_data().data(i));
            }
        }
    }
}

TEST(test_chunk_segment, ProjectBulkGrowingFallback) {
    auto schema = std::make_shared<Schema>();
    auto pk = schema->AddDebugField("pk", DataType::INT64);
    auto field = schema->AddDebugField("value", DataType::INT8, true);
    schema->set_primary_field_id(pk);
    auto dataset = segcore::DataGen(schema, 8);
    auto segment = segcore::CreateGrowingSegment(schema, empty_index_meta);
    segment->Insert(0,
                    8,
                    dataset.row_ids_.data(),
                    dataset.timestamps_.data(),
                    std::make_shared<InsertRecordProto>(*dataset.raw_));
    ASSERT_EQ(segment->CaptureReadSnapshot(), nullptr);
    auto values = dataset.get_col<int8_t>(field);
    auto valid = dataset.get_col_valid(field);
    const int64_t offsets[] = {3, 1, 3, 0};
    TargetBitmap validity(4);
    auto result = segcore::bulk_script_field_data(
        nullptr, field, DataType::INT8, offsets, 4, segment.get(), validity);
    ASSERT_EQ(result->Length(), 4);
    auto* output = static_cast<const int8_t*>(result->Data());
    for (int64_t i = 0; i < 4; ++i) {
        EXPECT_EQ(validity[i], valid[offsets[i]]);
        if (valid[offsets[i]]) {
            EXPECT_EQ(output[i], values[offsets[i]]);
        }
    }
}

TEST(test_chunk_segment, ProjectBulkPrefersResidentFieldData) {
    auto schema = std::make_shared<Schema>();
    auto pk = schema->AddDebugField("pk", DataType::INT64);
    auto field = schema->AddDebugField("value", DataType::INT64);
    auto vec = schema->AddDebugField(
        "vec", DataType::VECTOR_FLOAT, 4, knowhere::metric::L2);
    schema->set_primary_field_id(pk);
    auto segment = CreateColdVectorOutputSegment(schema, vec, 5);
    const int64_t offsets[] = {3, 1, 3, 0};
    auto expected = segment->bulk_subscript(nullptr, field, offsets, 4);
    const int64_t index_values[] = {10001, 10002, 10003, 10004, 10005};
    auto opened = test::consumer::BuildScalarReader(
        field, DataType::INT64, "STL_SORT", 5, index_values);
    auto info = test::consumer::MakeLoadIndexInfo(
        std::move(opened), DataType::INT64, field.get());
    info.load_resource_request.reset();
    segment->LoadIndex(info);
    auto& config = segcore::SegcoreConfig::default_config();
    auto original = config.get_prefer_field_data_when_index_has_raw_data();
    auto restore = folly::makeGuard([&] {
        config.set_prefer_field_data_when_index_has_raw_data(original);
    });
    config.set_prefer_field_data_when_index_has_raw_data(true);
    TargetBitmap validity(4);
    auto result = segcore::bulk_script_field_data(
        nullptr, field, DataType::INT64, offsets, 4, segment.get(), validity);
    const auto* output = static_cast<const int64_t*>(result->Data());
    EXPECT_EQ(validity.count(), 4);
    for (int64_t i = 0; i < 4; ++i) {
        EXPECT_EQ(output[i], expected->scalars().long_data().data(i));
    }
    config.set_prefer_field_data_when_index_has_raw_data(false);
    result = segcore::bulk_script_field_data(
        nullptr, field, DataType::INT64, offsets, 4, segment.get(), validity);
    output = static_cast<const int64_t*>(result->Data());
    for (int64_t i = 0; i < 4; ++i) {
        EXPECT_EQ(output[i], index_values[offsets[i]]);
    }
}

TEST(test_chunk_segment, ScalarRawDataRequiresValueReader) {
    using Sealed = segcore::ChunkedSegmentSealedImpl;
    auto& config = segcore::SegcoreConfig::default_config();
    auto original = config.get_prefer_field_data_when_index_has_raw_data();
    auto restore = folly::makeGuard([&] {
        config.set_prefer_field_data_when_index_has_raw_data(original);
    });
    config.set_prefer_field_data_when_index_has_raw_data(false);

    for (const std::string scenario : {"missing_index",
                                       "predicate_only",
                                       "missing_runtime",
                                       "initialization_error"}) {
        SCOPED_TRACE(scenario);
        auto schema = std::make_shared<Schema>();
        auto pk = schema->AddDebugField("pk", DataType::INT64);
        auto field = schema->AddDebugField("value", DataType::INT64);
        auto vec = schema->AddDebugField(
            "vec", DataType::VECTOR_FLOAT, 4, knowhere::metric::L2);
        schema->set_primary_field_id(pk);
        auto segment = CreateColdVectorOutputSegment(schema, vec, 5);
        auto* sealed = dynamic_cast<Sealed*>(segment.get());
        ASSERT_NE(sealed, nullptr);
        const int64_t offsets[] = {3, 1, 0};
        auto expected = segment->bulk_subscript(nullptr, field, offsets, 3);
        const int64_t values[] = {10, 20, 30, 40, 50};
        auto opened = test::consumer::BuildScalarReader(
            field,
            DataType::INT64,
            scenario == "predicate_only" ? "INVERTED" : "STL_SORT",
            5,
            values);
        EXPECT_EQ(opened.caps.value_lookup, scenario != "predicate_only");
        auto info = test::consumer::MakeLoadIndexInfo(
            std::move(opened), DataType::INT64, field.get());
        // Deliberately contradict the predicate-only index's real capability.
        info.load_resource_request->has_raw_data = true;
        segment->LoadIndex(info);
        ASSERT_TRUE(sealed->IndexHasRawData(field));
        ASSERT_TRUE(segment->HasFieldData(field));
        auto current = sealed->TestGetPublishedStateSnapshot();
        auto runtime = sealed->TestCloneMutableRuntimeResourceState();
        auto entries = runtime->indexes.Entries(field);
        ASSERT_EQ(entries.size(), 1);
        if (scenario == "missing_index") {
            runtime->indexes.Drop(entries.front().key);
        } else if (scenario == "initialization_error") {
            runtime->indexes.Register(
                std::make_shared<segcore::IndexInventory::Entry>(
                    entries.front(),
                    [](OpContext*) -> segcore::IndexInventory::ResolvedData {
                        throw SegcoreError(ErrorCode::FollyCancel,
                                           "injected reader cancellation");
                    }));
        }
        Sealed::StateDelta delta;
        delta.runtime = scenario == "missing_runtime"
                            ? nullptr
                            : sealed->TestFreezeRuntimeResourceState(runtime);
        auto snapshot = sealed->TestBuildNextPublishedState(current, delta);
        if (scenario == "missing_index" || scenario == "missing_runtime") {
            // NormalizePublishedState derives scalar index_has_raw_data from
            // runtime->indexes, so inject the contradicted raw-data claim
            // directly to exercise CreateScalarValueReaderFromState.
            EXPECT_FALSE(snapshot->index_has_raw_data.contains(field) &&
                         snapshot->index_has_raw_data.at(field));
            snapshot->index_has_raw_data[field] = true;
        }
        ASSERT_TRUE(snapshot->index_has_raw_data.at(field));
        TargetBitmap validity(3);
        int64_t output[3] = {};
        for (bool protobuf : {false, true}) {
            SCOPED_TRACE(protobuf);
            try {
                if (protobuf) {
                    sealed->bulk_subscript_from_state(
                        snapshot, nullptr, field, offsets, 3);
                } else {
                    sealed->bulk_subscript_from_state(snapshot,
                                                      nullptr,
                                                      field,
                                                      DataType::INT64,
                                                      offsets,
                                                      3,
                                                      output,
                                                      validity,
                                                      true);
                }
                ADD_FAILURE() << "raw-data index contract must not fall back";
            } catch (const SegcoreError& error) {
                if (scenario == "initialization_error") {
                    EXPECT_EQ(error.get_error_code(), ErrorCode::FollyCancel);
                } else {
                    EXPECT_EQ(error.get_error_code(),
                              ErrorCode::UnexpectedError);
                    EXPECT_NE(
                        std::string(error.what()).find("index has raw data"),
                        std::string::npos);
                    EXPECT_NE(std::string(error.what())
                                  .find(std::to_string(field.get())),
                              std::string::npos);
                }
            }
        }
        if (scenario == "missing_runtime") {
            continue;
        }
        // Without the raw-data claim, both APIs must still read the column.
        snapshot->index_has_raw_data[field] = false;
        sealed->bulk_subscript_from_state(snapshot,
                                          nullptr,
                                          field,
                                          DataType::INT64,
                                          offsets,
                                          3,
                                          output,
                                          validity,
                                          true);
        EXPECT_EQ(validity.count(), 3);
        for (int i = 0; i < 3; ++i) {
            EXPECT_EQ(output[i], expected->scalars().long_data().data(i));
        }
        auto retrieved = sealed->bulk_subscript_from_state(
            snapshot, nullptr, field, offsets, 3);
        EXPECT_EQ(retrieved->SerializeAsString(),
                  expected->SerializeAsString());
    }
}

TEST(test_chunk_segment, ViewReadStateRetainsColumnsAndSharesDeletes) {
    constexpr int64_t row_count = 16;
    auto schema = std::make_shared<Schema>();
    auto pk_id = schema->AddDebugField("pk", DataType::INT64);
    auto scalar_id = schema->AddDebugField("scalar", DataType::INT64);
    auto vector_id = schema->AddDebugField(
        "vec", DataType::VECTOR_FLOAT, 4, knowhere::metric::L2);
    schema->set_primary_field_id(pk_id);
    auto segment = CreateColdVectorOutputSegment(schema, vector_id, row_count);
    auto* primary =
        dynamic_cast<segcore::ChunkedSegmentSealedImpl*>(segment.get());
    ASSERT_NE(primary, nullptr);
    auto retained = primary->PinReadState();
    auto primary_state = segcore::ChunkedSegmentSealedImpl::ToPublishedState(
        primary->CaptureReadSnapshot());
    auto retained_state = segcore::ChunkedSegmentSealedImpl::ToPublishedState(
        retained->CaptureReadSnapshot());
    // Forks own their cache lifetime while retaining the same immutable
    // column/index resources. Copying metadata must not duplicate the data.
    EXPECT_NE(primary_state, retained_state);
    EXPECT_NE(primary_state->expr_cache_generation,
              retained_state->expr_cache_generation);
    EXPECT_EQ(primary_state->fields, retained_state->fields);
    EXPECT_EQ(primary_state->load_info, retained_state->load_info);
    EXPECT_EQ(primary_state->runtime, retained_state->runtime);

    query::Plan plan(schema);
    plan.target_entries_ = {pk_id, scalar_id};
    auto before = MakeSearchResult({0, 3});
    retained->TestFillTargetEntry(&plan, before);
    primary->DropFieldData(scalar_id);
    EXPECT_FALSE(primary->HasFieldData(scalar_id));
    EXPECT_TRUE(retained->HasFieldData(scalar_id));
    auto after = MakeSearchResult({0, 3});
    retained->TestFillTargetEntry(&plan, after);
    EXPECT_EQ(before.output_fields_data_.at(scalar_id)->SerializeAsString(),
              after.output_fields_data_.at(scalar_id)->SerializeAsString());

    proto::schema::IDs ids;
    ids.mutable_int_id()->add_data(
        before.output_fields_data_.at(pk_id)->scalars().long_data().data(0));
    Timestamp delete_ts = primary->get_max_timestamp() + 100;
    primary->Delete(1, &ids, &delete_ts);
    EXPECT_EQ(primary->get_deleted_count(), 1);
    EXPECT_EQ(retained->get_deleted_count(), 1);
}

TEST(test_chunk_segment, EmptyViewScopeRetainsPrimaryKeyMetadata) {
    for (auto type : {DataType::INT64, DataType::VARCHAR}) {
        auto schema = std::make_shared<Schema>();
        auto pk = schema->AddDebugField("pk", type);
        schema->set_primary_field_id(pk);
        auto layout = std::make_shared<const segcore::SealedFieldLayout>(
            schema, segcore::LoadScope({}));
        const auto primary = layout->get_primary_field_id();
        ASSERT_TRUE(primary.has_value());
        EXPECT_EQ(primary->get(), pk.get());
        EXPECT_EQ(layout->get_primary_field_type(), type);
        EXPECT_FALSE(layout->IsFieldInLoadScope(pk));
        EXPECT_FALSE(layout->ShouldLoadField(pk));
        segcore::ChunkedSegmentSealedImpl physical(
            layout, nullptr, segcore::SegcoreConfig::default_config(), 1);
        auto read = physical.PinReadState();
        EXPECT_THROW(read->ValidateLogicalFields({pk}), SegcoreError);
    }
}

TEST(test_chunk_segment, ViewScopeDoesNotLoadExcludedTTLField) {
    auto schema = std::make_shared<Schema>();
    auto pk = schema->AddDebugField("pk", DataType::INT64);
    auto ttl = schema->AddDebugField("ttl", DataType::TIMESTAMPTZ);
    auto value = schema->AddDebugField("value", DataType::INT64);
    schema->set_primary_field_id(pk);
    schema->set_ttl_field_id(ttl);
    auto layout = std::make_shared<const segcore::SealedFieldLayout>(
        schema,
        segcore::LoadScope({pk.get(), value.get()}, {pk.get(), value.get()}));
    segcore::ChunkedSegmentSealedImpl physical(
        layout, nullptr, segcore::SegcoreConfig::default_config(), 1);
    auto read = physical.PinReadState();
    EXPECT_FALSE(layout->IsFieldInLoadScope(ttl));
    EXPECT_FALSE(layout->ShouldLoadField(ttl));
    EXPECT_NO_THROW(read->ValidateLogicalFields({pk, value}));
    EXPECT_THROW(read->ValidateLogicalFields({ttl}), SegcoreError);
}

TEST(test_chunk_segment, ViewReadSchemaControlsTTLWithSharedReadState) {
    auto schema = std::make_shared<Schema>();
    auto pk = schema->AddDebugField("pk", DataType::INT64);
    auto ttl = schema->AddDebugField("ttl", DataType::TIMESTAMPTZ);
    auto value = schema->AddDebugField("value", DataType::INT64);
    schema->set_primary_field_id(pk);
    schema->set_ttl_field_id(ttl);
    auto layout = std::make_shared<const segcore::SealedFieldLayout>(
        schema,
        segcore::LoadScope({pk.get(), ttl.get(), value.get()},
                           {pk.get(), value.get()}));
    segcore::ChunkedSegmentSealedImpl physical(
        layout, nullptr, segcore::SegcoreConfig::default_config(), 1);
    auto read = physical.PinReadState();
    // TTL dependencies are eager only when included in the required scope.
    EXPECT_TRUE(layout->ShouldLoadField(ttl));
    EXPECT_NO_THROW(read->ValidateLogicalFields({pk, ttl, value}));

    // Sharing physical columns must not select the query's TTL policy.
    auto no_ttl = std::make_shared<Schema>();
    no_ttl->AddDebugField("pk", DataType::INT64);
    no_ttl->AddDebugField("ttl", DataType::TIMESTAMPTZ);
    no_ttl->AddDebugField("value", DataType::INT64);
    no_ttl->set_primary_field_id(pk);
    exec::QueryContext old_view("old", read.get(), 0, 100);
    exec::QueryContext new_view("new", read.get(), 0, 100);
    old_view.set_read_schema(no_ttl);
    new_view.set_read_schema(schema);
    EXPECT_EQ(exec::CreateTTLFieldFilterExpression(&old_view), nullptr);
    EXPECT_NE(exec::CreateTTLFieldFilterExpression(&new_view), nullptr);
}

TEST(test_chunk_segment, SealedReadsRetainPreparingSchema) {
    auto previous_snapshot_setting =
        ENABLE_LATEST_DELETE_SNAPSHOT_OPTIMIZATION.exchange(true);
    auto restore_snapshot_setting = folly::makeGuard([&] {
        ENABLE_LATEST_DELETE_SNAPSHOT_OPTIMIZATION.store(
            previous_snapshot_setting);
    });
    auto preparing = std::make_shared<Schema>();
    auto pk = preparing->AddDebugField("pk", DataType::INT64);
    auto vector = preparing->AddDebugField(
        "vector", DataType::VECTOR_FLOAT, 4, knowhere::metric::L2);
    preparing->set_primary_field_id(pk);
    auto query_schema = std::make_shared<Schema>(*preparing);
    std::weak_ptr<Schema> retired = preparing;
    auto segment = CreateColdVectorOutputSegment(preparing, vector, 16);
    auto* physical =
        dynamic_cast<segcore::ChunkedSegmentSealedImpl*>(segment.get());
    auto read = physical->PinReadState();
    preparing.reset();
    ASSERT_FALSE(retired.expired());

    query::Plan plan(query_schema);
    plan.target_entries_ = {pk};
    auto result = MakeSearchResult({0});
    read->TestFillTargetEntry(&plan, result);
    proto::schema::IDs ids;
    ids.mutable_int_id()->add_data(
        result.output_fields_data_.at(pk)->scalars().long_data().data(0));
    auto timestamp = physical->get_max_timestamp() + 100;
    physical->Delete(1, &ids, &timestamp);
    EXPECT_EQ(physical->get_real_count(), 15);
    EXPECT_EQ(read->get_real_count(), 15);
    // Replayed or repeated deletes count physical row offsets only once.
    physical->Delete(1, &ids, &timestamp);
    ++timestamp;
    physical->Delete(1, &ids, &timestamp);
    EXPECT_EQ(physical->get_real_count(), 15);
    EXPECT_EQ(read->get_real_count(), 15);
    EXPECT_FALSE(retired.expired());

    // Historical replay after a streaming delete must be included immediately,
    // even if a timestamped query bitmap snapshot predates the replay.
    auto next = MakeSearchResult({1});
    read->TestFillTargetEntry(&plan, next);
    proto::schema::IDs historical;
    historical.mutable_int_id()->add_data(
        next.output_fields_data_.at(pk)->scalars().long_data().data(0));
    LoadDeletedRecordInfo replay{&timestamp, &historical, 1};
    physical->LoadDeletedRecord(replay);
    physical->LoadDeletedRecord(replay);
    EXPECT_EQ(physical->get_real_count(), 14);
    EXPECT_EQ(read->get_real_count(), 14);

    physical->ClearData();
    EXPECT_EQ(physical->get_real_count(), 0);
    EXPECT_EQ(read->get_real_count(), 14);
    segment.reset();
    EXPECT_FALSE(retired.expired());  // the retained read still owns its layout
    read.reset();
    EXPECT_TRUE(retired.expired());
}

TEST(test_chunk_segment, ReadStateForkPreparesEarlierSchemaIndependently) {
    auto newer = std::make_shared<Schema>();
    auto pk = newer->AddDebugField("pk", DataType::INT64);
    auto vec = newer->AddDebugField(
        "vec", DataType::VECTOR_FLOAT, 4, knowhere::metric::L2);
    newer->set_primary_field_id(pk);
    newer->set_schema_version(2);
    auto segment = CreateColdVectorOutputSegment(newer, vec, 16);
    auto* primary =
        dynamic_cast<segcore::ChunkedSegmentSealedImpl*>(segment.get());
    auto retained = primary->PinReadState();
    auto fork = retained->PinReadState();
    auto older = std::make_shared<Schema>(*newer);
    older->set_schema_version(1);
    fork->Reopen(older);
    EXPECT_EQ(fork->get_schema_snapshot()->get_schema_version(), 1);
    EXPECT_EQ(retained->get_schema_snapshot()->get_schema_version(), 2);
    EXPECT_EQ(primary->get_schema_snapshot()->get_schema_version(), 2);
    EXPECT_EQ(fork->get_row_count(), primary->get_row_count());
}

TEST(test_chunk_segment, OlderPlanChecksOnlyItsOwnFieldRange) {
    struct ReadinessSegment : segcore::ChunkedSegmentSealedImpl {
        using ChunkedSegmentSealedImpl::check_search;
        using ChunkedSegmentSealedImpl::ChunkedSegmentSealedImpl;
    };
    auto old_schema = std::make_shared<Schema>();
    auto pk = old_schema->AddDebugField("pk", DataType::INT64);
    old_schema->set_primary_field_id(pk);
    auto new_schema = std::make_shared<Schema>(*old_schema);
    auto added = new_schema->AddDebugField("added", DataType::INT64);

    auto dataset = segcore::DataGen(new_schema, 5);
    auto cm = milvus::storage::RemoteChunkManagerSingleton::GetInstance()
                  .GetRemoteChunkManager();
    auto segment = std::make_unique<ReadinessSegment>(
        new_schema,
        empty_index_meta,
        segcore::SegcoreConfig::default_config(),
        kSegmentID);
    segment->LoadFieldData(PrepareInsertBinlog(
        kCollectionID, kPartitionID, kSegmentID, dataset, cm));

    query::Plan plan(old_schema);
    plan.extra_info_opt_.emplace(pk.get() - START_USER_FIELDID + 1);
    plan.extra_info_opt_->add_involved_field(pk);
    ASSERT_NO_THROW(segment->check_search(&plan));

    // Enlarging the request must not accidentally mark unprepared columns ready.
    auto missing = FieldId(added.get() + 1);
    auto future_schema = std::make_shared<Schema>(*new_schema);
    future_schema->AddField(
        FieldName("missing"), missing, DataType::INT64, false, std::nullopt);
    query::Plan future_plan(future_schema);
    future_plan.extra_info_opt_.emplace(missing.get() - START_USER_FIELDID + 1);
    future_plan.extra_info_opt_->add_involved_field(missing);
    EXPECT_THROW(segment->check_search(&future_plan), SegcoreError);
}

TEST(test_chunk_segment, ReopenSkipsFunctionOutputFieldWithoutData) {
    auto old_schema = std::make_shared<Schema>();
    old_schema->set_schema_version(1);
    auto pk = old_schema->AddDebugField("pk", DataType::INT64);
    old_schema->set_primary_field_id(pk);

    auto segment = segcore::CreateSealedSegment(old_schema);

    constexpr int64_t row_count = 5;
    std::vector<int64_t> pk_values(row_count);
    std::iota(pk_values.begin(), pk_values.end(), 0);

    auto field_data =
        std::make_shared<FieldData<int64_t>>(DataType::INT64, false);
    field_data->FillFieldData(pk_values.data(), row_count);

    auto cm = milvus::storage::RemoteChunkManagerSingleton::GetInstance()
                  .GetRemoteChunkManager();
    auto load_info = PrepareSingleFieldInsertBinlog(
        kCollectionID, kPartitionID, kSegmentID, pk.get(), {field_data}, cm);
    segment->LoadFieldData(load_info);

    auto new_schema = std::make_shared<Schema>();
    new_schema->set_schema_version(2);
    new_schema->AddField(
        FieldName("pk"), pk, DataType::INT64, false, std::nullopt);
    new_schema->set_primary_field_id(pk);
    auto sparse = FieldId(pk.get() + 1);
    new_schema->AddField(FieldName("sparse_out"),
                         sparse,
                         DataType::VECTOR_SPARSE_U32_F32,
                         0,
                         std::nullopt,
                         false);
    new_schema->add_function_output_field_id(sparse);

    segment->Reopen(new_schema);
    EXPECT_FALSE(segment->FieldAccessible(sparse));
}

// #50783 defense-in-depth: GetFieldIndexMeta must throw (AssertInfo) rather than
// dereference end() for a missing field; assert() is compiled out under NDEBUG.
TEST(test_chunk_segment, GetFieldIndexMetaThrowsOnMissingField) {
    std::map<FieldId, FieldIndexMeta> field_metas;
    FieldId present(100);
    field_metas.emplace(
        present,
        FieldIndexMeta(
            present, {{"index_type", "IVF_FLAT"}, {"metric_type", "L2"}}, {}));
    CollectionIndexMeta meta(1024, std::move(field_metas));

    EXPECT_TRUE(meta.HasField(present));
    EXPECT_NO_THROW(meta.GetFieldIndexMeta(present));
    EXPECT_FALSE(meta.HasField(FieldId(present.get() + 1)));
    EXPECT_THROW(meta.GetFieldIndexMeta(FieldId(present.get() + 1)),
                 SegcoreError);
}

TEST(test_chunk_segment, MissingStructElementOffsetsReturnsEmptyForOldRows) {
    auto old_schema = std::make_shared<Schema>();
    old_schema->set_schema_version(1);
    auto pk = old_schema->AddDebugField("pk", DataType::INT64);
    old_schema->set_primary_field_id(pk);

    auto segment = segcore::CreateSealedSegment(old_schema);

    constexpr int64_t row_count = 5;
    std::vector<int64_t> pk_values(row_count);
    std::iota(pk_values.begin(), pk_values.end(), 0);

    auto field_data =
        std::make_shared<FieldData<int64_t>>(DataType::INT64, false);
    field_data->FillFieldData(pk_values.data(), row_count);

    auto cm = milvus::storage::RemoteChunkManagerSingleton::GetInstance()
                  .GetRemoteChunkManager();
    auto load_info = PrepareSingleFieldInsertBinlog(
        kCollectionID, kPartitionID, kSegmentID, pk.get(), {field_data}, cm);
    segment->LoadFieldData(load_info);

    auto new_schema = std::make_shared<Schema>();
    new_schema->set_schema_version(2);
    new_schema->AddField(
        FieldName("pk"), pk, DataType::INT64, false, std::nullopt);
    new_schema->set_primary_field_id(pk);
    auto label = FieldId(pk.get() + 1);
    new_schema->AddField(FieldName("chunks[label]"),
                         label,
                         DataType::ARRAY,
                         DataType::VARCHAR,
                         true,
                         false);
    segment->Reopen(new_schema);

    auto offsets = segment->GetStructElementOffsets(label);
    ASSERT_NE(offsets, nullptr);
    EXPECT_EQ(offsets->GetRowCount(), row_count);
    EXPECT_EQ(offsets->GetTotalElementCount(), 0);
    ASSERT_TRUE(offsets->HasRowValidity());
    for (int64_t i = 0; i < row_count; ++i) {
        EXPECT_FALSE(offsets->IsRowValid(i));
    }
    for (int64_t i = 0; i <= row_count; ++i) {
        auto [start, end] = offsets->ElementIDRangeOfRow(i);
        EXPECT_EQ(start, 0);
        EXPECT_EQ(end, 0);
    }
}

TEST(test_chunk_segment,
     StructOffsetsBuiltDuringLoadPreferScalarAndSurviveEviction) {
    auto schema = std::make_shared<Schema>();
    auto pk = schema->AddDebugField("pk", DataType::INT64);
    schema->set_primary_field_id(pk);
    // The vector's ID and registration order must not select it over scalar
    // siblings. Among scalars, the lower ID is the deterministic source.
    auto vector = schema->AddDebugVectorArrayField(
        "items[vector]", DataType::VECTOR_FLOAT, 4, knowhere::metric::L2);
    auto label =
        schema->AddDebugArrayField("items[label]", DataType::INT64, false);
    auto score =
        schema->AddDebugArrayField("items[score]", DataType::INT32, false);
    auto unrelated = schema->AddDebugVectorArrayField(
        "other[vector]", DataType::VECTOR_FLOAT, 4, knowhere::metric::L2);
    auto schema_proto = schema->ToProto();
    auto* warmup = schema_proto.add_properties();
    warmup->set_key("warmup.vectorIndex");
    warmup->set_value("disable");
    schema = Schema::ParseFrom(schema_proto);
    constexpr int64_t rows = 5;
    constexpr int64_t elements_per_row = 3;
    auto dataset = segcore::DataGen(schema, rows, 42, 0, 1, elements_per_row);
    auto cm = storage::RemoteChunkManagerSingleton::GetInstance()
                  .GetRemoteChunkManager();
    auto load_info = PrepareInsertBinlog(
        kCollectionID, kPartitionID, kSegmentID, dataset, cm);
    for (auto field : {vector, label, score, unrelated}) {
        load_info.field_infos.at(field.get()).warmup_policy = "disable";
    }
    auto segment = segcore::CreateSealedSegment(schema);
    segment->LoadFieldData(load_info);
    auto* sealed =
        dynamic_cast<segcore::ChunkedSegmentSealedImpl*>(segment.get());
    ASSERT_NE(sealed, nullptr);
    auto state = sealed->TestGetPublishedStateSnapshot();
    auto offsets = state->runtime->struct_element_offsets_map.at(vector);
    ASSERT_NE(offsets, nullptr);
    EXPECT_EQ(offsets, state->runtime->struct_element_offsets_map.at(label));
    EXPECT_EQ(offsets, state->runtime->struct_element_offsets_map.at(score));
    EXPECT_EQ(offsets->GetTotalElementCount(), rows * elements_per_row);
    const int64_t first_row = 0;
    // A complete unordered load batch must choose the scalar with the lower
    // field ID, even when the vector has a still lower field ID.
    EXPECT_TRUE(state->runtime->fields.at(label)->CellsLoaded(&first_row, 1));
    for (auto field : {vector, score}) {
        EXPECT_FALSE(
            state->runtime->fields.at(field)->CellsLoaded(&first_row, 1));
    }
    // A vector-only struct pays the raw-read cost during load too.
    auto vector_only_offsets =
        state->runtime->struct_element_offsets_map.at(unrelated);
    ASSERT_NE(vector_only_offsets, nullptr);
    EXPECT_EQ(vector_only_offsets->GetTotalElementCount(),
              rows * elements_per_row);
    EXPECT_TRUE(
        state->runtime->fields.at(unrelated)->CellsLoaded(&first_row, 1));

    for (auto field : {label, unrelated}) {
        state->runtime->fields.at(field)->ManualEvictCache();
        EXPECT_FALSE(
            state->runtime->fields.at(field)->CellsLoaded(&first_row, 1));
    }
    auto read = segment->CaptureReadSnapshot();
    EXPECT_EQ(read->GetStructElementOffsets(score), offsets);
    EXPECT_EQ(read->GetStructElementOffsets(vector), offsets);
    EXPECT_EQ(vector_only_offsets, segment->GetStructElementOffsets(unrelated));
    for (auto field : {label, unrelated}) {
        EXPECT_FALSE(
            state->runtime->fields.at(field)->CellsLoaded(&first_row, 1));
    }
    segment->ClearData();
    EXPECT_EQ(segment->GetStructElementOffsets(label), nullptr);
    EXPECT_EQ(read->GetStructElementOffsets(label), offsets);
}

TEST(test_chunk_segment, StructOffsetsFromNullableVectorChunks) {
    auto schema = std::make_shared<Schema>();
    auto vector = schema->AddDebugVectorArrayField(
        "items[vector]", DataType::VECTOR_FLOAT, 2, knowhere::metric::L2, true);
    const auto& meta = (*schema)[vector];
    std::vector<std::vector<char>> buffers;
    auto column = BuildNullableVectorArrayColumn(
        meta,
        2,
        {{{false, {}}, {false, {}}},
         {{true, {}}, {true, {1, 2, 3, 4}}, {true, {5, 6}}}},
        buffers);
    OpContext ctx;
    auto offsets =
        StructElementOffsetsSealed::BuildFromColumn(*column, meta, 5, &ctx);
    EXPECT_EQ(offsets->GetTotalElementCount(), 3);
    EXPECT_EQ(offsets->ElementIDToRowID(0), std::make_pair(3, 0));
    EXPECT_EQ(offsets->ElementIDToRowID(2), std::make_pair(4, 0));
    EXPECT_EQ(offsets->ElementIDRangeOfRow(2), std::make_pair(0, 0));
    ASSERT_TRUE(offsets->HasRowValidity());
    EXPECT_FALSE(offsets->IsRowValid(0));
    EXPECT_FALSE(offsets->IsRowValid(1));
    EXPECT_TRUE(offsets->IsRowValid(2));  // empty, rather than null
    EXPECT_TRUE(offsets->IsRowValid(3));
    EXPECT_TRUE(offsets->IsRowValid(4));
}

TEST(test_chunk_segment,
     StructOffsetsLoadFailurePreservesPublishedStateAndRetries) {
    auto schema = std::make_shared<Schema>();
    auto pk = schema->AddDebugField("pk", DataType::INT64);
    schema->set_primary_field_id(pk);
    auto field = schema->AddDebugVectorArrayField(
        "items[vector]", DataType::VECTOR_FLOAT, 2, knowhere::metric::L2, true);
    constexpr int64_t rows = 5;
    auto data = segcore::DataGen(schema, rows, 42, 0, 1, 2);
    auto segment = CreateSealedWithFieldDataLoaded(schema, data);
    auto* sealed =
        dynamic_cast<segcore::ChunkedSegmentSealedImpl*>(segment.get());
    ASSERT_NE(sealed, nullptr);
    auto current = sealed->TestGetPublishedStateSnapshot();
    auto read = segment->CaptureReadSnapshot();
    auto old_offsets = read->GetStructElementOffsets(field);
    ASSERT_NE(old_offsets, nullptr);
    EXPECT_EQ(old_offsets->GetTotalElementCount(), rows * 2);
    current->runtime->fields.at(field)->ManualEvictCache();
    auto probe = std::make_shared<OffsetsPreparationProbe>();
    std::vector<std::vector<char>> buffers;
    auto column = BuildNullableVectorArrayColumn((*schema)[field],
                                                 2,
                                                 {{{false, {}},
                                                   {false, {}},
                                                   {true, {}},
                                                   {true, {1, 2, 3, 4}},
                                                   {true, {5, 6}}}},
                                                 buffers,
                                                 probe);

    auto publish_replacement = [&] {
        auto runtime = sealed->TestCloneMutableRuntimeResourceState();
        segcore::ChunkedSegmentSealedImpl::StateDelta initial;
        initial.fields = current->fields;
        initial.load_info = current->load_info;
        initial.runtime = sealed->TestFreezeRuntimeResourceState(runtime);
        initial.commit_ts = current->commit_ts;
        auto staged = sealed->TestBuildNextPublishedState(current, initial);
        segcore::ChunkedSegmentSealedImpl::StateDelta final;
        final.fields = current->fields;
        final.load_info = current->load_info;
        final.commit_ts = current->commit_ts;
        const auto calls_before_publish = probe->calls;
        sealed->TestStageLoadFieldDataThenPublish(
            field,
            column,
            rows,
            DataType::VECTOR_ARRAY,
            schema,
            runtime,
            staged.get(),
            current,
            final,
            [&] {
                EXPECT_EQ(probe->calls, calls_before_publish);
                EXPECT_EQ(sealed->TestGetPublishedStateSnapshot(), current);
                EXPECT_EQ(read->GetStructElementOffsets(field), old_offsets);
            });
    };
    for (const auto& [failure, code] :
         {std::pair{OffsetsPreparationProbe::Failure::Read,
                    ErrorCode::FileReadFailed},
          std::pair{OffsetsPreparationProbe::Failure::Cancel,
                    ErrorCode::FollyCancel},
          std::pair{OffsetsPreparationProbe::Failure::Allocation,
                    ErrorCode::MemAllocateFailed}}) {
        SCOPED_TRACE(static_cast<int>(failure));
        probe->failure = failure;
        try {
            publish_replacement();
            FAIL() << "expected offsets construction to reject publication";
        } catch (const SegcoreError& error) {
            EXPECT_EQ(error.get_error_code(), code);
        }
        EXPECT_EQ(sealed->TestGetPublishedStateSnapshot(), current);
        EXPECT_EQ(segment->GetStructElementOffsets(field), old_offsets);
    }
    probe->failure = OffsetsPreparationProbe::Failure::None;
    publish_replacement();
    auto offsets = segment->GetStructElementOffsets(field);
    ASSERT_NE(offsets, nullptr);
    EXPECT_NE(offsets, old_offsets);
    EXPECT_EQ(offsets->GetTotalElementCount(), 3);
    EXPECT_EQ(read->GetStructElementOffsets(field), old_offsets);
    EXPECT_EQ(old_offsets->GetTotalElementCount(), rows * 2);
    EXPECT_TRUE(old_offsets->IsRowValid(0));
    EXPECT_FALSE(offsets->IsRowValid(0));
    EXPECT_TRUE(offsets->IsRowValid(2));  // valid empty array
    EXPECT_EQ(probe->calls, 4);
    column->ManualEvictCache();
    EXPECT_EQ(segment->GetStructElementOffsets(field), offsets);
    EXPECT_EQ(probe->calls, 4);
}

// A sibling loaded after the struct offsets were published shares them: every
// child of a struct row has the same element count, so the mapping is not
// rebuilt per child.
TEST(test_chunk_segment, StructOffsetsSharedBySiblingLoadedLater) {
    auto schema = std::make_shared<Schema>();
    auto first =
        schema->AddDebugArrayField("items[first]", DataType::INT32, false);
    auto second =
        schema->AddDebugArrayField("items[second]", DataType::INT32, false);
    constexpr int64_t row_count = 3;
    auto dataset = segcore::DataGen(schema,
                                    row_count,
                                    /*seed=*/42,
                                    /*ts_offset=*/0,
                                    /*repeat_count=*/1,
                                    /*array_len=*/2);
    auto cm = milvus::storage::RemoteChunkManagerSingleton::GetInstance()
                  .GetRemoteChunkManager();
    auto make_load_info = [&](FieldId field_id) {
        for (const auto& data : dataset.raw_->fields_data()) {
            if (data.field_id() == field_id.get()) {
                auto field_data = segcore::CreateFieldDataFromDataArray(
                    row_count, &data, (*schema)[field_id]);
                return PrepareSingleFieldInsertBinlog(kCollectionID,
                                                      kPartitionID,
                                                      kSegmentID,
                                                      field_id.get(),
                                                      {field_data},
                                                      cm);
            }
        }
        ThrowInfo(ErrorCode::UnexpectedError,
                  "field {} missing from generated test data",
                  field_id.get());
        return LoadFieldDataInfo{};
    };
    auto segment = segcore::CreateSealedSegment(schema);
    segment->LoadFieldData(make_load_info(second));
    auto published = segment->GetStructElementOffsets(second);
    ASSERT_NE(published, nullptr);
    EXPECT_EQ(published->GetTotalElementCount(), row_count * 2);

    segment->LoadFieldData(make_load_info(first));
    auto shared = segment->GetStructElementOffsets(first);
    ASSERT_NE(shared, nullptr);
    EXPECT_EQ(shared.get(), published.get());
    EXPECT_EQ(segment->GetStructElementOffsets(second).get(), published.get());
}

TEST(test_chunk_segment, ReopenRebuildsOffsetsAfterProviderDrop) {
    auto schema = std::make_shared<Schema>();
    schema->set_schema_version(1);
    auto pk = schema->AddDebugField("pk", DataType::INT64);
    schema->set_primary_field_id(pk);
    auto first =
        schema->AddDebugArrayField("items[first]", DataType::INT32, false);
    auto second =
        schema->AddDebugArrayField("items[second]", DataType::INT32, false);
    auto dataset = segcore::DataGen(schema, 3, 42, 0, 1, 2);
    auto segment = CreateSealedWithFieldDataLoaded(schema, dataset);
    auto before = segment->GetStructElementOffsets(first);
    ASSERT_NE(before, nullptr);

    auto next = std::make_shared<Schema>();
    next->set_schema_version(2);
    next->AddField(FieldName("pk"), pk, DataType::INT64, false, std::nullopt);
    next->set_primary_field_id(pk);
    next->AddField(FieldName("items[second]"),
                   second,
                   DataType::ARRAY,
                   DataType::INT32,
                   false,
                   false);
    segment->Reopen(next);
    EXPECT_EQ(segment->GetStructElementOffsets(first), nullptr);
    auto after = segment->GetStructElementOffsets(second);
    ASSERT_NE(after, nullptr);
    EXPECT_NE(after.get(), before.get());
    EXPECT_EQ(after->GetTotalElementCount(), before->GetTotalElementCount());
}

TEST(test_chunk_segment, ReopenBackfillsNonnullableStructChildElements) {
    auto schema = std::make_shared<Schema>();
    schema->set_schema_version(1);
    auto pk = schema->AddDebugField("pk", DataType::INT64);
    schema->set_primary_field_id(pk);
    auto source =
        schema->AddDebugArrayField("items[source]", DataType::INT32, false);
    auto dataset = segcore::DataGen(schema, 3, 42, 0, 1, 2);
    auto segment = CreateSealedWithFieldDataLoaded(schema, dataset);

    auto next = std::make_shared<Schema>();
    next->set_schema_version(2);
    next->AddField(FieldName("pk"), pk, DataType::INT64, false, std::nullopt);
    next->set_primary_field_id(pk);
    next->AddField(FieldName("items[source]"),
                   source,
                   DataType::ARRAY,
                   DataType::INT32,
                   false,
                   false);
    FieldId added(source.get() + 1);
    next->AddField(FieldName("items[added]"),
                   added,
                   DataType::ARRAY,
                   DataType::INT32,
                   false,
                   true);
    segment->Reopen(next);
    auto offsets = segment->GetStructElementOffsets(added);
    ASSERT_NE(offsets, nullptr);
    EXPECT_EQ(offsets.get(), segment->GetStructElementOffsets(source).get());
    const int64_t row_ids[] = {0, 1, 2};
    milvus::OpContext op_ctx;
    auto result = segment->bulk_subscript(&op_ctx, added, row_ids, 3);
    ASSERT_EQ(result->scalars().array_data().data_size(), 3);
    for (int i = 0; i < 3; ++i) {
        const auto length = offsets->ElementIDRangeOfRow(i).second -
                            offsets->ElementIDRangeOfRow(i).first;
        const auto& row = result->scalars().array_data().data(i);
        EXPECT_EQ(row.valid_data_size(), length);
        for (bool valid : row.valid_data()) {
            EXPECT_FALSE(valid);
        }
    }
}

TEST(test_chunk_segment, ReopenBackfillsNullableStructRows) {
    auto schema = std::make_shared<Schema>();
    schema->set_schema_version(1);
    auto pk = schema->AddDebugField("pk", DataType::INT64);
    schema->set_primary_field_id(pk);
    auto source =
        schema->AddDebugArrayField("items[source]", DataType::INT32, true);
    auto dataset = segcore::DataGen(schema, 3, 42, 0, 1, 2);
    for (auto& data : *dataset.raw_->mutable_fields_data()) {
        if (data.field_id() == source.get()) {
            MutableFieldDataRowValidData(&data)->Set(1, false);
            data.mutable_scalars()
                ->mutable_array_data()
                ->mutable_data(1)
                ->Clear();
        }
    }
    auto segment = CreateSealedWithFieldDataLoaded(schema, dataset);

    auto next = std::make_shared<Schema>();
    next->set_schema_version(2);
    next->AddField(FieldName("pk"), pk, DataType::INT64, false, std::nullopt);
    next->set_primary_field_id(pk);
    next->AddField(FieldName("items[source]"),
                   source,
                   DataType::ARRAY,
                   DataType::INT32,
                   true,
                   false);
    FieldId added(source.get() + 1);
    next->AddField(FieldName("items[added]"),
                   added,
                   DataType::ARRAY,
                   DataType::INT32,
                   true,
                   true);
    segment->Reopen(next);
    const int64_t row_ids[] = {0, 1, 2};
    milvus::OpContext op_ctx;
    auto result = segment->bulk_subscript(&op_ctx, added, row_ids, 3);
    const auto& validity = GetFieldDataRowValidData(*result);
    ASSERT_EQ(validity.size(), 3);
    EXPECT_TRUE(validity[0]);
    EXPECT_FALSE(validity[1]);
    EXPECT_TRUE(validity[2]);
    EXPECT_EQ(result->scalars().array_data().data(0).valid_data_size(), 2);
    EXPECT_EQ(result->scalars().array_data().data(1).valid_data_size(), 0);
    EXPECT_EQ(result->scalars().array_data().data(2).valid_data_size(), 2);
}

// The backfill of an added element-nullable sub-field takes the parent row
// validity from the struct offsets, which were built from the scalar child.
// It must not read the validity of a VectorArray sibling that comes first in
// the schema, because reading it pins the vector payload of a cold column.
TEST(test_chunk_segment,
     ReopenBackfillReadsRowValidityFromOffsetsNotVectorSibling) {
    auto schema = std::make_shared<Schema>();
    schema->set_schema_version(1);
    auto pk = schema->AddDebugField("pk", DataType::INT64);
    schema->set_primary_field_id(pk);
    auto vec = schema->AddDebugVectorArrayField(
        "items[vec]", DataType::VECTOR_FLOAT, 2, knowhere::metric::L2, true);
    auto ints =
        schema->AddDebugArrayField("items[ints]", DataType::INT32, true);
    constexpr int64_t rows = 3;
    auto dataset = segcore::DataGen(schema, rows, 42, 0, 1, 2);
    for (auto& data : *dataset.raw_->mutable_fields_data()) {
        if (data.field_id() == ints.get()) {
            MutableFieldDataRowValidData(&data)->Set(1, false);
            data.mutable_scalars()
                ->mutable_array_data()
                ->mutable_data(1)
                ->Clear();
        }
    }
    auto segment = CreateSealedWithFieldDataLoaded(schema, dataset);
    auto* sealed =
        dynamic_cast<segcore::ChunkedSegmentSealedImpl*>(segment.get());
    ASSERT_NE(sealed, nullptr);

    auto probe = std::make_shared<OffsetsPreparationProbe>();
    std::vector<std::vector<char>> buffers;
    auto column = BuildNullableVectorArrayColumn(
        (*schema)[vec],
        2,
        {{{true, {1, 2, 3, 4}}, {false, {}}, {true, {5, 6, 7, 8}}}},
        buffers,
        probe);
    auto runtime = sealed->TestCloneMutableRuntimeResourceState();
    runtime->fields[vec] = column;
    sealed->TestPublishRuntimeResourceState(runtime);

    auto next = std::make_shared<Schema>();
    next->set_schema_version(2);
    next->AddField(FieldName("pk"), pk, DataType::INT64, false, std::nullopt);
    next->set_primary_field_id(pk);
    next->AddField(FieldMeta(FieldName("items[vec]"),
                             vec,
                             DataType::VECTOR_ARRAY,
                             DataType::VECTOR_FLOAT,
                             2,
                             knowhere::metric::L2,
                             true,
                             false));
    next->AddField(FieldName("items[ints]"),
                   ints,
                   DataType::ARRAY,
                   DataType::INT32,
                   true,
                   false);
    FieldId added(ints.get() + 1);
    next->AddField(FieldName("items[added]"),
                   added,
                   DataType::ARRAY,
                   DataType::INT32,
                   true,
                   true);
    segment->Reopen(next);

    EXPECT_EQ(probe->validity_read_calls, 0);
    const int64_t row_ids[] = {0, 1, 2};
    milvus::OpContext op_ctx;
    auto result = segment->bulk_subscript(&op_ctx, added, row_ids, rows);
    const auto& validity = GetFieldDataRowValidData(*result);
    ASSERT_EQ(validity.size(), rows);
    EXPECT_TRUE(validity[0]);
    EXPECT_FALSE(validity[1]);
    EXPECT_TRUE(validity[2]);
    EXPECT_EQ(result->scalars().array_data().data(0).valid_data_size(), 2);
    EXPECT_EQ(result->scalars().array_data().data(1).valid_data_size(), 0);
    EXPECT_EQ(result->scalars().array_data().data(2).valid_data_size(), 2);
}

namespace {

// A collection schema with an INT64 primary key (field 100) and, when
// struct_children is not empty, a nullable struct "items" (field 101) with
// nullable INT32 Array sub-fields; element_nullable marks sub-fields added
// after the struct was created. with_late_field adds a nullable INT64 field
// "late" (field 104), added after the struct.
SchemaPtr
ParseStructProviderSchema(
    int32_t version,
    const std::vector<std::pair<int64_t, bool>>& struct_children,
    bool with_late_field = false) {
    proto::schema::CollectionSchema proto;
    proto.set_name("struct_provider");
    proto.set_version(version);
    auto* pk = proto.add_fields();
    pk->set_fieldid(100);
    pk->set_name("pk");
    pk->set_data_type(proto::schema::DataType::Int64);
    pk->set_is_primary_key(true);
    if (!struct_children.empty()) {
        auto* items = proto.add_struct_array_fields();
        items->set_fieldid(101);
        items->set_name("items");
        items->set_nullable(true);
        for (const auto& [field_id, element_nullable] : struct_children) {
            auto* child = items->add_fields();
            child->set_fieldid(field_id);
            child->set_name(field_id == 102 ? "items[old]" : "items[added]");
            child->set_data_type(proto::schema::DataType::Array);
            child->set_element_type(proto::schema::DataType::Int32);
            child->set_nullable(true);
            child->set_element_nullable(element_nullable);
            auto* capacity = child->add_type_params();
            capacity->set_key("max_capacity");
            capacity->set_value("16");
        }
    }
    if (with_late_field) {
        auto* late = proto.add_fields();
        late->set_fieldid(104);
        late->set_name("late");
        late->set_data_type(proto::schema::DataType::Int64);
        late->set_nullable(true);
    }
    // Schema::ParseFrom ignores proto.version(); Reopen compares schema
    // versions, so set it the way segment_c.cpp does.
    auto schema = Schema::ParseFrom(proto);
    schema->set_schema_version(version);
    return schema;
}

// Binlogs for stored_fields, plus an STL_SORT index (which has raw data) for
// each of indexed_fields, built without a binlog of that field.
proto::segcore::SegmentLoadInfo
StructProviderLoadInfo(const std::vector<int64_t>& stored_fields,
                       int64_t rows,
                       const std::vector<int64_t>& indexed_fields = {}) {
    proto::segcore::SegmentLoadInfo info;
    info.set_segmentid(kSegmentID);
    info.set_num_of_rows(rows);
    for (auto field_id : stored_fields) {
        auto* binlog = info.add_binlog_paths();
        binlog->set_fieldid(field_id);
        auto* log = binlog->add_binlogs();
        log->set_entries_num(rows);
        log->set_log_path(fmt::format("struct_provider/{}/0", field_id));
    }
    for (auto field_id : indexed_fields) {
        auto* index = info.add_index_infos();
        index->set_fieldid(field_id);
        index->set_indexid(field_id * 10);
        index->set_buildid(field_id * 10);
        index->set_num_rows(rows);
        index->add_index_file_paths(
            fmt::format("struct_provider/index/{}", field_id));
        auto* index_type = index->add_index_params();
        index_type->set_key("index_type");
        index_type->set_value("STL_SORT");
    }
    return info;
}

}  // namespace

// The field-id rule of the struct offsets fallback: a segment that stores a
// field written after the struct appeared but none of the struct's current
// sub-fields lost its offsets provider; a segment that stores only older
// fields predates the struct.
TEST(test_chunk_segment,
     StructProviderCheckTellsDroppedProviderFromOlderSegment) {
    auto schema = ParseStructProviderSchema(3, {{103, true}});
    auto check = [&](const std::vector<int64_t>& stored) {
        segcore::SegmentLoadInfo info(StructProviderLoadInfo(stored, 3),
                                      schema);
        segcore::ChunkedSegmentSealedImpl::TestCheckStructProviderNotDropped(
            segcore::SealedFieldLayout(
                schema, segcore::LoadScope::FromLegacySchema(*schema)),
            info,
            "items");
    };
    try {
        check({100, 102});
        FAIL() << "a segment whose struct sub-fields were all dropped must "
                  "not get all-zero offsets";
    } catch (const SegcoreError& error) {
        EXPECT_EQ(error.get_error_code(), ErrorCode::DataFormatBroken);
    }
    EXPECT_NO_THROW(check({100}));       // predates the struct
    EXPECT_NO_THROW(check({100, 103}));  // provider stored, not loaded yet
}

// An index built after the struct appeared, for a field the segment has no
// binlog of (built from the field's default), does not show when the
// segment's rows were written: a segment whose row columns all predate the
// struct still gets null struct rows.
TEST(test_chunk_segment, StructProviderCheckIgnoresIndexOnlyFields) {
    auto schema = ParseStructProviderSchema(3, {{103, true}}, true);
    auto check = [&](const std::vector<int64_t>& stored,
                     const std::vector<int64_t>& indexed) {
        segcore::SegmentLoadInfo info(
            StructProviderLoadInfo(stored, 3, indexed), schema);
        // Fixture guard: the index must count as raw data for the load, or
        // this test would not cover the index-only field.
        ASSERT_TRUE(info.FieldIndexHasRawData(FieldId(104)));
        segcore::ChunkedSegmentSealedImpl::TestCheckStructProviderNotDropped(
            segcore::SealedFieldLayout(
                schema, segcore::LoadScope::FromLegacySchema(*schema)),
            info,
            "items");
    };
    EXPECT_NO_THROW(check({100}, {104}));
    // A row column of a dropped sub-field still fails, index or not.
    EXPECT_THROW(check({100, 102}, {104}), SegcoreError);
}

// Sealed load and Reopen: a struct added after the segment was written gives
// its old rows null struct rows.
TEST(test_chunk_segment, ReopenWholeStructAddedLaterStaysNull) {
    auto schema = ParseStructProviderSchema(1, {});
    constexpr int64_t rows = 3;
    auto dataset = segcore::DataGen(schema, rows, 42, 0, 1, 2);
    auto segment = CreateSealedWithFieldDataLoaded(schema, dataset);
    segment->SetLoadInfo(StructProviderLoadInfo({100}, rows));

    segment->Reopen(ParseStructProviderSchema(2, {{103, true}}));
    const int64_t row_ids[] = {0, 1, 2};
    milvus::OpContext op_ctx;
    auto result = segment->bulk_subscript(&op_ctx, FieldId(103), row_ids, rows);
    const auto& validity = GetFieldDataRowValidData(*result);
    ASSERT_EQ(validity.size(), rows);
    for (int i = 0; i < rows; ++i) {
        EXPECT_FALSE(validity[i]);
    }
}

// The same on Reopen when the segment's only field newer than the struct
// comes from an index with raw data built from the field's default: the
// segment has no row column of it, so its rows still predate the struct.
TEST(test_chunk_segment, ReopenWholeStructAddedLaterIgnoresIndexOnlyField) {
    auto schema = ParseStructProviderSchema(1, {}, true);
    constexpr int64_t rows = 3;
    auto dataset = segcore::DataGen(schema, rows, 42, 0, 1, 2);
    auto segment = CreateSealedWithFieldDataLoaded(schema, dataset);
    segment->SetLoadInfo(StructProviderLoadInfo({100}, rows, {104}));

    segment->Reopen(ParseStructProviderSchema(2, {{103, true}}, true));
    const int64_t row_ids[] = {0, 1, 2};
    milvus::OpContext op_ctx;
    auto result = segment->bulk_subscript(&op_ctx, FieldId(103), row_ids, rows);
    const auto& validity = GetFieldDataRowValidData(*result);
    ASSERT_EQ(validity.size(), rows);
    for (int i = 0; i < rows; ++i) {
        EXPECT_FALSE(validity[i]);
    }
}

// After a sub-field was added and the only stored one dropped, the segment's
// struct offsets would come from the backfilled sub-field. In this process it
// still holds the counts of the dropped one, but a cold load of the same
// segment has nothing to derive them from, so Reopen fails in both cases.
TEST(test_chunk_segment, ReopenAfterProviderDropFailsEvenWithBackfillInMemory) {
    auto schema = ParseStructProviderSchema(1, {{102, false}});
    constexpr int64_t rows = 3;
    auto dataset = segcore::DataGen(schema, rows, 42, 0, 1, 2);
    auto segment = CreateSealedWithFieldDataLoaded(schema, dataset);
    segment->SetLoadInfo(StructProviderLoadInfo({100, 102}, rows));

    segment->Reopen(ParseStructProviderSchema(2, {{102, false}, {103, true}}));
    try {
        segment->Reopen(ParseStructProviderSchema(3, {{103, true}}));
        FAIL() << "dropping the only stored struct sub-field must fail the "
                  "reopen";
    } catch (const SegcoreError& error) {
        EXPECT_EQ(error.get_error_code(), ErrorCode::DataFormatBroken);
    }
}

TEST(test_chunk_segment, ReopenKeepsOffsetsAfterDroppingOnlyRealChild) {
    auto schema = std::make_shared<Schema>();
    schema->set_schema_version(1);
    auto pk = schema->AddDebugField("pk", DataType::INT64);
    schema->set_primary_field_id(pk);
    auto source =
        schema->AddDebugArrayField("items[source]", DataType::INT32, true);
    auto dataset = segcore::DataGen(schema, 3, 42, 0, 1, 2);
    for (auto& data : *dataset.raw_->mutable_fields_data()) {
        if (data.field_id() == source.get()) {
            MutableFieldDataRowValidData(&data)->Set(1, false);
            data.mutable_scalars()
                ->mutable_array_data()
                ->mutable_data(1)
                ->Clear();
        }
    }
    auto segment = CreateSealedWithFieldDataLoaded(schema, dataset);

    auto make_schema = [&](int64_t version, bool keep_source, bool add_later) {
        auto next = std::make_shared<Schema>();
        next->set_schema_version(version);
        next->AddField(
            FieldName("pk"), pk, DataType::INT64, false, std::nullopt);
        next->set_primary_field_id(pk);
        if (keep_source) {
            next->AddField(FieldName("items[source]"),
                           source,
                           DataType::ARRAY,
                           DataType::INT32,
                           true,
                           false);
        }
        FieldId backfilled(source.get() + 1);
        next->AddField(FieldName("items[backfilled]"),
                       backfilled,
                       DataType::ARRAY,
                       DataType::INT32,
                       true,
                       true);
        if (add_later) {
            next->AddField(FieldName("items[later]"),
                           FieldId(backfilled.get() + 1),
                           DataType::ARRAY,
                           DataType::INT32,
                           true,
                           true);
        }
        return next;
    };

    FieldId backfilled(source.get() + 1);
    FieldId later(backfilled.get() + 1);
    segment->Reopen(make_schema(2, true, false));
    segment->Reopen(make_schema(3, false, false));
    EXPECT_EQ(segment->GetStructElementOffsets(source), nullptr);
    auto offsets = segment->GetStructElementOffsets(backfilled);
    ASSERT_NE(offsets, nullptr);
    EXPECT_EQ(offsets->GetTotalElementCount(), 4);

    segment->Reopen(make_schema(4, false, true));
    offsets = segment->GetStructElementOffsets(later);
    ASSERT_NE(offsets, nullptr);
    EXPECT_EQ(offsets->GetTotalElementCount(), 4);
    const int64_t row_ids[] = {0, 1, 2};
    milvus::OpContext op_ctx;
    auto result = segment->bulk_subscript(&op_ctx, later, row_ids, 3);
    const auto& validity = GetFieldDataRowValidData(*result);
    ASSERT_EQ(validity.size(), 3);
    EXPECT_TRUE(validity[0]);
    EXPECT_FALSE(validity[1]);
    EXPECT_TRUE(validity[2]);
    ASSERT_EQ(result->scalars().array_data().data_size(), 3);
    EXPECT_EQ(result->scalars().array_data().data(0).valid_data_size(), 2);
    EXPECT_EQ(result->scalars().array_data().data(1).valid_data_size(), 0);
    EXPECT_EQ(result->scalars().array_data().data(2).valid_data_size(), 2);
}

// #52877: lazy reopen may skip the drop-only schema and see the old and new
// StructArrays as one same-name transition with disjoint child field IDs.
TEST(test_chunk_segment,
     ReopenInvalidatesOffsetsForReaddedStructArrayWithSameName) {
    auto old_schema = std::make_shared<Schema>();
    old_schema->set_schema_version(1);
    auto pk = old_schema->AddDebugField("pk", DataType::INT64);
    old_schema->set_primary_field_id(pk);
    auto old_label = old_schema->AddDebugArrayField(
        "chunks[label]", DataType::VARCHAR, true);
    auto old_score =
        old_schema->AddDebugArrayField("chunks[score]", DataType::INT32, true);

    constexpr int64_t row_count = 5;
    constexpr int64_t array_len = 3;
    auto dataset = segcore::DataGen(old_schema,
                                    row_count,
                                    /*seed=*/42,
                                    /*ts_offset=*/0,
                                    /*repeat_count=*/1,
                                    array_len);
    auto segment = CreateSealedWithFieldDataLoaded(old_schema, dataset);

    auto old_offsets = segment->GetStructElementOffsets(old_label);
    ASSERT_NE(old_offsets, nullptr);
    ASSERT_EQ(old_offsets.get(),
              segment->GetStructElementOffsets(old_score).get());
    // DataGen marks alternating rows valid for nullable scalar fields, starting
    // with row 0. Sealed binlog serialization drops payloads from null rows, so
    // only the three valid rows contribute elements to the shared offsets.
    constexpr int64_t valid_row_count = (row_count + 1) / 2;
    ASSERT_EQ(old_offsets->GetTotalElementCount(), valid_row_count * array_len);

    auto new_schema = std::make_shared<Schema>();
    new_schema->set_schema_version(2);
    new_schema->AddField(
        FieldName("pk"), pk, DataType::INT64, false, std::nullopt);
    new_schema->set_primary_field_id(pk);
    auto new_label = FieldId(old_score.get() + 1);
    auto new_score = FieldId(new_label.get() + 1);
    new_schema->AddField(FieldName("chunks[label]"),
                         new_label,
                         DataType::ARRAY,
                         DataType::VARCHAR,
                         true,
                         false);
    new_schema->AddField(FieldName("chunks[score]"),
                         new_score,
                         DataType::ARRAY,
                         DataType::INT32,
                         true,
                         false);

    // Model lazy reopen skipping the intermediate drop-only schema: the struct
    // name is unchanged, while every child field ID belongs to a new generation.
    segment->Reopen(new_schema);

    auto new_offsets = segment->GetStructElementOffsets(new_label);
    ASSERT_NE(new_offsets, nullptr);
    EXPECT_NE(new_offsets.get(), old_offsets.get());
    EXPECT_EQ(new_offsets.get(),
              segment->GetStructElementOffsets(new_score).get());
    EXPECT_EQ(new_offsets->GetRowCount(), row_count);
    EXPECT_EQ(new_offsets->GetTotalElementCount(), 0);
    EXPECT_EQ(segment->GetStructElementOffsets(old_label), nullptr);
    EXPECT_EQ(segment->GetStructElementOffsets(old_score), nullptr);
}

TEST(test_chunk_segment, InitialSegmentsHavePrivateLoadScopes) {
    auto schema = std::make_shared<Schema>();
    auto pk = schema->AddDebugField("pk", DataType::INT64);
    auto left = schema->AddDebugField("left", DataType::INT64);
    auto right = schema->AddDebugField("right", DataType::INT64);
    schema->set_primary_field_id(pk);
    auto schema_proto = schema->ToProto();
    segcore::Collection collection(&schema_proto);
    proto::segcore::SegmentLoadInfo info;
    info.set_segmentid(1);
    info.set_num_of_rows(16);
    auto blob = info.SerializeAsString();
    for (const auto& fields : {std::vector<int64_t>{pk.get(), left.get()},
                               std::vector<int64_t>{pk.get(), right.get()}}) {
        CSegmentInterface raw = nullptr;
        auto status = NewSealedSegmentWithCollection(
            &collection,
            1,
            &raw,
            false,
            reinterpret_cast<const uint8_t*>(blob.data()),
            blob.size(),
            fields.data(),
            fields.size());
        ASSERT_EQ(status.error_code, 0);
        std::unique_ptr<segcore::SegmentInterface> segment(
            static_cast<segcore::SegmentInterface*>(raw));
        auto* sealed =
            dynamic_cast<segcore::ChunkedSegmentSealedImpl*>(segment.get());
        auto loaded_schema = sealed->get_schema_snapshot();
        EXPECT_TRUE(loaded_schema->IsFieldInLoadScope(FieldId(fields[1])));
        EXPECT_FALSE(loaded_schema->IsFieldInLoadScope(
            fields[1] == left.get() ? right : left));
        EXPECT_TRUE(collection.get_schema()->IsFieldInLoadScope(left));
        EXPECT_TRUE(collection.get_schema()->IsFieldInLoadScope(right));
    }
}

TEST(test_chunk_segment, ReopenSharesCachedColumnGroupsForSameManifest) {
    auto schema = std::make_shared<Schema>();
    auto pk = schema->AddDebugField("pk", DataType::INT64);
    schema->set_primary_field_id(pk);
    auto dataset = segcore::DataGen(schema, 5, 42);
    auto segment = CreateSealedWithFieldDataLoaded(schema, dataset);
    auto* base =
        dynamic_cast<segcore::ChunkedSegmentSealedImpl*>(segment.get());
    auto schema_proto = schema->ToProto();
    segcore::Collection collection(&schema_proto);

    proto::segcore::SegmentLoadInfo info;
    info.set_num_of_rows(5);
    info.set_manifest_path(R"({"ver":3,"base_path":"segment"})");
    auto groups = std::make_shared<milvus_storage::api::ColumnGroups>();
    base->SetLoadInfo(info, {groups, nullptr});

    auto reopen = [&](segcore::ChunkedSegmentSealedImpl& read,
                      const LoonManifest& manifest) {
        const auto blob = info.SerializeAsString();
        const int64_t field = pk.get();
        auto* future = AsyncReopenSealedSegmentWithManifest(
            {},
            &read,
            &collection,
            reinterpret_cast<const uint8_t*>(blob.data()),
            blob.size(),
            &field,
            1,
            &manifest);
        auto release = folly::makeGuard([&] { future_destroy(future); });
        std::promise<void> ready;
        auto done = ready.get_future();
        future_register_ready_callback(
            future,
            [](CLockedGoMutex* state) {
                reinterpret_cast<std::promise<void>*>(state)->set_value();
            },
            reinterpret_cast<CLockedGoMutex*>(&ready));
        done.wait();
        void* result = nullptr;
        return future_leak_and_get(future, &result);
    };

    LoonManifest unused_manifest{};
    unused_manifest.column_groups.num_of_column_groups = 1;
    // Import would fail because the nonzero count has no backing array.
    info.set_manifest_path(R"({"base_path":"segment","ver":3,"size":8})");
    auto first = base->PinReadState();
    auto second = first->PinReadState();
    for (auto* read : {first.get(), second.get()}) {
        auto status = reopen(*read, unused_manifest);
        ASSERT_EQ(status.error_code, 0) << status.error_msg;
        EXPECT_EQ(read->TestGetLoadInfoSnapshot()->GetCachedColumnGroups(),
                  groups);
    }

    LoonManifest next_manifest{};
    info.set_manifest_path(R"({"ver":4,"base_path":"segment"})");
    auto status = reopen(*second, next_manifest);
    ASSERT_EQ(status.error_code, 0) << status.error_msg;
    auto next_groups =
        second->TestGetLoadInfoSnapshot()->GetCachedColumnGroups();
    EXPECT_NE(next_groups, nullptr);
    EXPECT_NE(next_groups, groups);
    EXPECT_EQ(first->TestGetLoadInfoSnapshot()->GetCachedColumnGroups(),
              groups);
}

TEST(test_chunk_segment, VortexReplacementRebuildsSiblingOffsets) {
    auto schema = std::make_shared<Schema>();
    const FieldId pk(100), scalar(101), child(102);
    schema->AddField(
        FieldMeta(FieldName("pk"), pk, DataType::INT64, false, std::nullopt));
    schema->set_primary_field_id(pk);
    schema->AddField(FieldMeta(FieldName("value"),
                               scalar,
                               DataType::INT64,
                               false,
                               std::nullopt,
                               "",
                               LOCAL_FORMAT_VORTEX));
    schema->AddField(FieldMeta(FieldName("items[label]"),
                               child,
                               DataType::ARRAY,
                               DataType::INT64,
                               true,
                               true,
                               std::nullopt,
                               "",
                               LOCAL_FORMAT_VORTEX));
    auto segment = segcore::CreateSealedSegment(schema);
    auto* sealed =
        dynamic_cast<segcore::ChunkedSegmentSealedImpl*>(segment.get());
    ASSERT_NE(sealed, nullptr);
    proto::segcore::SegmentLoadInfo info;
    info.set_storageversion(3);
    info.set_manifest_path("manifest");
    info.set_num_of_rows(5);
    auto groups = std::make_shared<milvus_storage::api::ColumnGroups>();
    auto group = std::make_shared<milvus_storage::api::ColumnGroup>();
    group->format = LOON_FORMAT_VORTEX;
    group->columns = {"101", "102"};
    groups->push_back(group);
    segcore::LoadDiffInputState existing;
    existing.struct_element_counts["items"] = {5, 12};
    existing.stored_fields.insert(child);
    existing.vortex_sources.emplace(
        child, segcore::RetainedVortexSource{child, 4096, false, 2});
    const std::vector<int64_t> fields{scalar.get(), child.get()};
    for (bool lazy : {false, true}) {
        SCOPED_TRACE(lazy);
        // A preload hint on either sibling makes the entire group eager.
        const auto layout = std::make_shared<const segcore::SealedFieldLayout>(
            schema,
            lazy ? segcore::LoadScope(fields)
                 : segcore::LoadScope(fields, fields));
        segcore::SegmentLoadInfo target(info, layout);
        target.SetCachedManifestMetadata({groups, {}});
        existing.fields = layout;
        segcore::LoadDiff rebind;
        auto& loads = lazy ? rebind.column_groups_to_lazyload
                           : rebind.column_groups_to_load;
        loads.push_back({0, {child}});
        const auto rebound =
            sealed->TestPrepareLoadActions(target, rebind, layout, existing);
        EXPECT_TRUE(rebound.struct_offsets_to_build.empty());

        segcore::LoadDiff diff;
        auto& replacements = lazy ? diff.column_groups_to_lazyreplace
                                  : diff.column_groups_to_replace;
        replacements.push_back({0, {scalar}});
        auto plan =
            sealed->TestPrepareLoadActions(target, diff, layout, existing);
        const auto& actions = lazy ? plan.column_groups_to_lazyreplace
                                   : plan.column_groups_to_replace;
        ASSERT_EQ(actions.size(), 1);
        ASSERT_EQ(actions.front().field_ids.size(), 2);
        ASSERT_TRUE(plan.struct_offsets_to_build.contains("items"));
        const auto& source = plan.struct_offsets_to_build.at("items").source;
        ASSERT_TRUE(source.has_value());
        EXPECT_EQ(source->get(), child.get());
    }
}

TEST(test_chunk_segment, PlanStructOffsetsOncePerChangedParent) {
    auto schema = std::make_shared<Schema>();
    auto pk = schema->AddDebugField("pk", DataType::INT64);
    schema->set_primary_field_id(pk);
    auto label =
        schema->AddDebugArrayField("items[label]", DataType::INT64, true);
    auto score = schema->AddDebugArrayField(
        "items[score]", DataType::VARCHAR, true, true);
    auto segment = segcore::CreateSealedSegment(schema);
    auto* sealed =
        dynamic_cast<segcore::ChunkedSegmentSealedImpl*>(segment.get());
    ASSERT_NE(sealed, nullptr);
    auto layout = sealed->TestGetPublishedStateSnapshot()->fields;
    proto::segcore::SegmentLoadInfo info;
    info.set_num_of_rows(5);
    segcore::SegmentLoadInfo target(info, layout);
    segcore::LoadDiff diff;
    segcore::LoadDiffInputState existing;
    existing.fields = layout;
    auto check = [&](uint64_t bytes) {
        const auto prepared =
            sealed->TestPrepareLoadActions(target, diff, schema, existing);
        const auto estimate =
            segcore::EstimateLoadDiffResources(target, prepared, layout);
        EXPECT_EQ(estimate.profile.added_usage.memory_bytes, bytes);
        EXPECT_EQ(estimate.non_evictable.memory_bytes, bytes);
        EXPECT_EQ(estimate.profile.private_overhead.memory_bytes, 0);
    };
    check(6 * sizeof(int32_t) + sizeof(uint64_t));
    existing.struct_element_counts["items"] = {5, 5};
    check(0);
    diff.loaded_column_fields.insert(label);
    check(6 * sizeof(int32_t) + sizeof(uint64_t));
    info.set_storageversion(3);
    info.set_manifest_path("manifest");
    auto* descriptor = info.add_estimate_column_groups();
    descriptor->add_child_fields(label.get());
    descriptor->add_binlogs()->set_memory_size(4096);
    segcore::SegmentLoadInfo retained(info, layout);
    diff.loaded_column_fields.clear();
    existing.struct_element_counts.clear();
    existing.stored_fields.insert(label);
    existing.raw_proxies.emplace(
        label, segcore::LoadDiffInputState::RawProjection{label, false});
    const auto prepared =
        sealed->TestPrepareLoadActions(retained, diff, schema, existing);
    const auto estimate =
        segcore::EstimateLoadDiffResources(retained, prepared, layout);
    EXPECT_EQ(estimate.profile.added_usage.memory_bytes, 4096 + 32);
    EXPECT_EQ(estimate.non_evictable.memory_bytes, 32);
    EXPECT_GT(estimate.profile.shared_overhead.memory_bytes, 0);
    existing.raw_proxies.at(label).mmap = true;
    const auto mapped =
        sealed->TestPrepareLoadActions(retained, diff, schema, existing);
    const auto mapped_estimate =
        segcore::EstimateLoadDiffResources(retained, mapped, layout);
    EXPECT_EQ(mapped_estimate.profile.added_usage.disk_bytes, 4096);
    EXPECT_EQ(mapped_estimate.profile.added_usage.memory_bytes, 32);
    existing.raw_proxies.clear();
    const auto warm =
        sealed->TestPrepareLoadActions(retained, diff, schema, existing);
    EXPECT_EQ(segcore::EstimateLoadDiffResources(retained, warm, layout)
                  .profile.added_usage.memory_bytes,
              32);
    existing.vortex_sources.emplace(
        label, segcore::RetainedVortexSource{label, 987, true});
    auto vortex =
        sealed->TestPrepareLoadActions(retained, diff, schema, existing);
    EXPECT_EQ(segcore::EstimateLoadDiffResources(retained, vortex, layout)
                  .profile.added_usage.disk_bytes,
              987);

    existing.struct_element_counts["items"] = {5, 12};
    diff.text_indexes_to_create[score] = {};
    const auto text_only =
        sealed->TestPrepareLoadActions(retained, diff, schema, existing);
    EXPECT_TRUE(text_only.struct_offsets_to_build.empty());
    EXPECT_EQ(text_only.text_indexes_to_create.at(score).element_count, 12);
    existing.struct_element_counts["items"].rows = 4;
    EXPECT_FALSE(
        sealed->TestPrepareLoadActions(retained, diff, schema, existing)
            .text_indexes_to_create.at(score)
            .element_count.has_value());
    diff.fields_to_fill_default.push_back(score);
    existing.struct_element_counts["items"] = {5, 12};
    auto count = [&]() {
        auto actions =
            sealed->TestPrepareLoadActions(retained, diff, schema, existing);
        return actions.text_indexes_to_create.at(score).element_count;
    };
    EXPECT_EQ(count(), 12);
    existing.struct_element_counts["items"].rows = 4;
    EXPECT_FALSE(count().has_value());
    existing.struct_element_counts["items"].rows = 5;
    existing.stored_fields.clear();
    EXPECT_FALSE(count().has_value());
    diff.fields_to_fill_default.push_back(label);
    EXPECT_EQ(count(), 0);
}

TEST(test_chunk_segment, ReadStateLoadScopeReleasesStructOffsets) {
    auto schema = std::make_shared<Schema>();
    auto pk = schema->AddDebugField("pk", DataType::INT64);
    schema->set_primary_field_id(pk);
    auto label =
        schema->AddDebugArrayField("chunks[label]", DataType::VARCHAR, true);
    auto score =
        schema->AddDebugArrayField("chunks[score]", DataType::INT32, true);
    auto dataset = segcore::DataGen(schema, 5, 42, 0, 1, 3);
    auto segment = CreateSealedWithFieldDataLoaded(schema, dataset);
    auto* primary =
        dynamic_cast<segcore::ChunkedSegmentSealedImpl*>(segment.get());
    auto old = primary->PinReadState();
    auto offsets = old->GetStructElementOffsets(label);
    ASSERT_NE(offsets, nullptr);
    std::weak_ptr<typename decltype(offsets)::element_type> retired = offsets;
    offsets.reset();

    // QueryViews bind required fields explicitly; legacy Schema load fields
    // only control preloading and do not remove fields from the layout.
    auto target = std::make_shared<const segcore::SealedFieldLayout>(
        schema, segcore::LoadScope({pk.get()}));
    auto narrowed = primary->PinReadState();
    narrowed->Reopen(target);
    EXPECT_EQ(narrowed->GetStructElementOffsets(label), nullptr);
    EXPECT_EQ(narrowed->GetStructElementOffsets(score), nullptr);
    EXPECT_EQ(old->GetStructElementOffsets(label), retired.lock());
    EXPECT_EQ(old->GetStructElementOffsets(score), retired.lock());
    EXPECT_TRUE(schema->IsFieldInLoadScope(label));
    EXPECT_TRUE(schema->IsFieldInLoadScope(score));
    primary->AdoptReadState(*narrowed);
    EXPECT_EQ(primary->GetStructElementOffsets(label), nullptr);
    EXPECT_EQ(primary->GetStructElementOffsets(score), nullptr);
    EXPECT_FALSE(retired.expired());  // the old View still owns its offsets
    old.reset();
    EXPECT_TRUE(retired.expired());
}

TEST(test_chunk_segment, SearchOnSealedColumnBruteForceUsesOriginalTopk) {
    int dim = 16;
    int chunk_num = 2;
    int chunk_size = 64;

    DeferRelease defer;

    int total_row_count = chunk_num * chunk_size;
    int bitset_size = (total_row_count + 7) / 8;

    auto schema = std::make_shared<Schema>();
    auto fakevec_id = schema->AddDebugField(
        "fakevec", DataType::VECTOR_FLOAT, dim, knowhere::metric::L2);
    auto field_meta = schema->operator[](fakevec_id);

    std::vector<std::unique_ptr<Chunk>> chunks;
    std::vector<int64_t> num_rows_per_chunk;
    for (int i = 0; i < chunk_num; i++) {
        num_rows_per_chunk.push_back(chunk_size);
        auto dataset = segcore::DataGen(schema, chunk_size);
        auto data = dataset.get_col<float>(fakevec_id);
        auto buf_size = static_cast<int>(sizeof(float) * data.size());

        char* buf = new char[buf_size];
        defer.AddDefer([buf]() { delete[] buf; });
        memcpy(buf, data.data(), buf_size);

        auto chunk_mmap_guard =
            std::make_shared<ChunkMmapGuard>(nullptr, 0, "");
        chunks.emplace_back(
            std::make_unique<FixedWidthChunk>(chunk_size,
                                              dim,
                                              buf,
                                              buf_size,
                                              sizeof(float),
                                              false,
                                              chunk_mmap_guard));
    }

    auto translator = std::make_unique<TestChunkTranslator>(
        num_rows_per_chunk, "", std::move(chunks));
    auto slot =
        cachinglayer::Manager::GetInstance().CreateCacheSlot<milvus::Chunk>(
            std::move(translator), nullptr);
    auto column = std::make_shared<ChunkedColumn>(std::move(slot), field_meta);

    SearchInfo search_info;
    search_info.search_params_ = knowhere::Json{
        {knowhere::meta::METRIC_TYPE, knowhere::metric::L2},
    };
    search_info.field_id_ = fakevec_id;
    search_info.metric_type_ = knowhere::metric::L2;
    search_info.topk_ = 5;
    search_info.global_refine_enable_ = true;
    search_info.search_topk_ratio_ = 3.0;
    search_info.refine_topk_ratio_ = 2.0;

    uint8_t* bitset_data = new uint8_t[bitset_size];
    defer.AddDefer([bitset_data]() { delete[] bitset_data; });
    std::fill(bitset_data, bitset_data + bitset_size, 0);
    BitsetView bv(bitset_data, total_row_count);

    auto query_ds = segcore::DataGen(schema, 1);
    auto col_query_data = query_ds.get_col<float>(fakevec_id);
    auto query_data = col_query_data.data();
    auto index_info = std::map<std::string, std::string>{};
    SearchResult search_result;
    milvus::OpContext op_context;
    query::SearchOnSealedColumn(*schema,
                                column.get(),
                                search_info,
                                index_info,
                                query_data,
                                nullptr,
                                1,
                                total_row_count,
                                bv,
                                &op_context,
                                search_result);

    ASSERT_EQ(search_result.unity_topK_, search_info.topk_);
    ASSERT_EQ(search_result.seg_offsets_.size(), search_info.topk_);
    ASSERT_EQ(search_result.distances_.size(), search_info.topk_);
}

TEST(test_chunk_segment,
     SearchOnSealedColumnNullableVectorArrayUsesLogicalRowOffsets) {
    constexpr int64_t dim = 2;
    constexpr int64_t row_count = 6;

    auto schema = std::make_shared<Schema>();
    auto vec_id =
        schema->AddDebugVectorArrayField("profile[embedding]",
                                         DataType::VECTOR_FLOAT,
                                         dim,
                                         knowhere::metric::MAX_SIM_COSINE,
                                         true);
    auto field_meta = schema->operator[](vec_id);

    std::vector<std::vector<char>> buffers;
    auto column = BuildNullableVectorArrayColumn(field_meta,
                                                 dim,
                                                 {{{false, {}},
                                                   {true, {}},
                                                   {true, {1.0F, 0.0F}},
                                                   {true, {0.0F, 1.0F}},
                                                   {true, {}},
                                                   {true, {-1.0F, 0.0F}}}},
                                                 buffers);
    ASSERT_FALSE(column->GetOffsetMapping().IsEnabled());
    auto offsets_pw = column->VectorArrayOffsets(nullptr, 0);
    const std::array<size_t, row_count + 1> expected_offsets{
        0, 0, 0, 1, 2, 2, 3};
    for (int64_t i = 0; i <= row_count; ++i) {
        ASSERT_EQ(offsets_pw.get()[i], expected_offsets[i]);
    }

    SearchInfo search_info;
    search_info.search_params_ = knowhere::Json{
        {knowhere::meta::METRIC_TYPE, knowhere::metric::MAX_SIM_COSINE}};
    search_info.field_id_ = vec_id;
    search_info.metric_type_ = knowhere::metric::MAX_SIM_COSINE;
    search_info.topk_ = 3;

    const std::array<float, dim> query{1.0F, 0.0F};
    const std::array<size_t, 2> query_offsets{0, 1};
    const std::map<std::string, std::string> index_info;
    milvus::OpContext op_context;

    auto run_search = [&](const BitsetView& bitset) {
        SearchResult result;
        query::SearchOnSealedColumn(*schema,
                                    column.get(),
                                    search_info,
                                    index_info,
                                    query.data(),
                                    query_offsets.data(),
                                    1,
                                    row_count,
                                    bitset,
                                    &op_context,
                                    result);
        return result;
    };

    auto result = run_search(BitsetView{});
    ASSERT_EQ(result.seg_offsets_.size(), 3);
    ASSERT_EQ(result.distances_.size(), 3);
    EXPECT_EQ(result.seg_offsets_[0], 2);
    EXPECT_EQ(result.seg_offsets_[1], 3);
    EXPECT_EQ(result.seg_offsets_[2], 5);
    EXPECT_FLOAT_EQ(result.distances_[0], 1.0F);
    EXPECT_FLOAT_EQ(result.distances_[1], 0.0F);
    EXPECT_FLOAT_EQ(result.distances_[2], -1.0F);

    // Bitsets are also in logical row space for sealed raw VECTOR_ARRAY.
    std::array<uint8_t, 1> filtered_bits{1U << 3};
    auto filtered_result =
        run_search(BitsetView(filtered_bits.data(), row_count));
    ASSERT_EQ(filtered_result.seg_offsets_.size(), 3);
    EXPECT_EQ(filtered_result.seg_offsets_[0], 2);
    EXPECT_EQ(filtered_result.seg_offsets_[1], 5);
    EXPECT_EQ(filtered_result.seg_offsets_[2], INVALID_SEG_OFFSET);
    EXPECT_FLOAT_EQ(filtered_result.distances_[0], 1.0F);
    EXPECT_FLOAT_EQ(filtered_result.distances_[1], -1.0F);
    EXPECT_TRUE(column->GetOffsetMapping().IsEnabled());
    EXPECT_EQ(column->GetOffsetMapping().GetValidCount(), 5);
    const std::array<size_t, 6> expected_valid_offsets{0, 0, 1, 2, 2, 3};
    const auto& valid_offsets = column->GetValidArrayOffsetsInChunk(0);
    ASSERT_EQ(valid_offsets.size(), expected_valid_offsets.size());
    for (size_t i = 0; i < expected_valid_offsets.size(); ++i) {
        EXPECT_EQ(valid_offsets[i], expected_valid_offsets[i]);
    }
}

TEST(test_chunk_segment,
     SearchOnSealedColumnNullableVectorArrayUsesCachedChunkOffsets) {
    constexpr int64_t dim = 2;
    constexpr int64_t row_count = 7;

    auto schema = std::make_shared<Schema>();
    auto vec_id =
        schema->AddDebugVectorArrayField("profile[embedding]",
                                         DataType::VECTOR_FLOAT,
                                         dim,
                                         knowhere::metric::MAX_SIM_COSINE,
                                         true);
    auto field_meta = schema->operator[](vec_id);

    std::vector<std::vector<char>> buffers;
    auto column = BuildNullableVectorArrayColumn(
        field_meta,
        dim,
        {{{false, {}}, {true, {}}, {true, {1.0F, 0.0F}}},
         {{false, {}},
          {true, {0.0F, 1.0F}},
          {true, {}},
          {true, {-1.0F, 0.0F}}}},
        buffers);

    SearchInfo search_info;
    search_info.search_params_ = knowhere::Json{
        {knowhere::meta::METRIC_TYPE, knowhere::metric::MAX_SIM_COSINE}};
    search_info.field_id_ = vec_id;
    search_info.metric_type_ = knowhere::metric::MAX_SIM_COSINE;
    search_info.topk_ = 3;

    const std::array<float, dim> query{1.0F, 0.0F};
    const std::array<size_t, 2> query_offsets{0, 1};
    const std::map<std::string, std::string> index_info;
    milvus::OpContext op_context;

    auto run_search = [&](const BitsetView& bitset) {
        SearchResult result;
        query::SearchOnSealedColumn(*schema,
                                    column.get(),
                                    search_info,
                                    index_info,
                                    query.data(),
                                    query_offsets.data(),
                                    1,
                                    row_count,
                                    bitset,
                                    &op_context,
                                    result);
        return result;
    };

    auto result = run_search(BitsetView{});
    ASSERT_EQ(result.seg_offsets_.size(), 3);
    EXPECT_EQ(result.seg_offsets_[0], 2);
    EXPECT_EQ(result.seg_offsets_[1], 4);
    EXPECT_EQ(result.seg_offsets_[2], 6);

    std::array<uint8_t, 1> filtered_bits{1U << 4};
    auto filtered_result =
        run_search(BitsetView(filtered_bits.data(), row_count));
    ASSERT_EQ(filtered_result.seg_offsets_.size(), 3);
    EXPECT_EQ(filtered_result.seg_offsets_[0], 2);
    EXPECT_EQ(filtered_result.seg_offsets_[1], 6);
    EXPECT_EQ(filtered_result.seg_offsets_[2], INVALID_SEG_OFFSET);

    const std::array<size_t, 3> chunk0_offsets{0, 0, 1};
    const std::array<size_t, 4> chunk1_offsets{0, 1, 1, 2};
    const auto& valid_offsets0 = column->GetValidArrayOffsetsInChunk(0);
    const auto& valid_offsets1 = column->GetValidArrayOffsetsInChunk(1);
    ASSERT_EQ(valid_offsets0.size(), chunk0_offsets.size());
    ASSERT_EQ(valid_offsets1.size(), chunk1_offsets.size());
    for (size_t i = 0; i < chunk0_offsets.size(); ++i) {
        EXPECT_EQ(valid_offsets0[i], chunk0_offsets[i]);
    }
    for (size_t i = 0; i < chunk1_offsets.size(); ++i) {
        EXPECT_EQ(valid_offsets1[i], chunk1_offsets[i]);
    }
}

// Test search on nullable vector field with all null vectors
// This test verifies that SearchOnSealedColumn returns empty results
// instead of crashing when all vectors are null
TEST(test_chunk_segment, TestSearchOnSealedWithAllNullVectors) {
    int dim = 16;
    int chunk_num = 2;
    int chunk_size = 100;

    DeferRelease defer;

    int total_row_count = chunk_num * chunk_size;
    int bitset_size = (total_row_count + 7) / 8;

    auto schema = std::make_shared<Schema>();
    // Create nullable vector field
    auto fakevec_id = schema->AddDebugField(
        "fakevec", DataType::VECTOR_FLOAT, dim, knowhere::metric::COSINE, true);

    auto field_meta = schema->operator[](fakevec_id);
    ASSERT_TRUE(field_meta.is_nullable());

    std::vector<std::unique_ptr<Chunk>> chunks;
    std::vector<int64_t> num_rows_per_chunk;

    for (int i = 0; i < chunk_num; i++) {
        num_rows_per_chunk.push_back(chunk_size);

        // Calculate buffer size: null_bitmap + vector_data
        int null_bitmap_bytes = (chunk_size + 7) / 8;
        int vector_data_size = chunk_size * dim * sizeof(float);
        int buf_size = null_bitmap_bytes + vector_data_size;

        char* buf = new char[buf_size];
        defer.AddDefer([buf]() { delete[] buf; });

        // Set null bitmap to all zeros (all vectors are null)
        std::fill(buf, buf + null_bitmap_bytes, 0);

        // Fill vector data with zeros (doesn't matter since all are null)
        std::fill(buf + null_bitmap_bytes, buf + buf_size, 0);

        auto chunk_mmap_guard =
            std::make_shared<ChunkMmapGuard>(nullptr, 0, "");
        chunks.emplace_back(
            std::make_unique<FixedWidthChunk>(chunk_size,
                                              dim,
                                              buf,
                                              buf_size,
                                              sizeof(float),
                                              true,
                                              chunk_mmap_guard));
    }

    auto translator = std::make_unique<TestChunkTranslator>(
        num_rows_per_chunk, "", std::move(chunks));
    auto slot =
        cachinglayer::Manager::GetInstance().CreateCacheSlot<milvus::Chunk>(
            std::move(translator), nullptr);
    auto column = std::make_shared<ChunkedColumn>(std::move(slot), field_meta);

    // Build valid row ids to initialize offset_mapping for nullable vectors
    column->BuildValidRowIds(nullptr);

    // Verify offset_mapping is enabled and valid count is 0
    const auto& offset_mapping = column->GetOffsetMapping();
    ASSERT_TRUE(offset_mapping.IsEnabled());
    ASSERT_EQ(offset_mapping.GetValidCount(), 0);

    SearchInfo search_info;
    auto search_conf = knowhere::Json{
        {knowhere::meta::METRIC_TYPE, knowhere::metric::COSINE},
    };
    search_info.search_params_ = search_conf;
    search_info.field_id_ = fakevec_id;
    search_info.metric_type_ = knowhere::metric::COSINE;
    search_info.topk_ = 10;

    uint8_t* bitset_data = new uint8_t[bitset_size];
    defer.AddDefer([bitset_data]() { delete[] bitset_data; });
    std::fill(bitset_data, bitset_data + bitset_size, 0);
    BitsetView bv(bitset_data, total_row_count);

    // Generate query vector
    std::vector<float> query_data(dim);
    for (int i = 0; i < dim; i++) {
        query_data[i] = static_cast<float>(i) / dim;
    }
    auto index_info = std::map<std::string, std::string>{};
    SearchResult search_result;
    milvus::OpContext op_context;

    // This should NOT crash and should return empty results
    query::SearchOnSealedColumn(*schema,
                                column.get(),
                                search_info,
                                index_info,
                                query_data.data(),
                                nullptr,
                                1,
                                total_row_count,
                                bv,
                                &op_context,
                                search_result);

    // Verify that all offsets are -1 (invalid) since no valid vectors exist
    ASSERT_EQ(search_result.seg_offsets_.size(), search_info.topk_);
    for (auto& offset : search_result.seg_offsets_) {
        ASSERT_EQ(offset, INVALID_SEG_OFFSET);
    }
    ASSERT_EQ(search_result.total_nq_, 1);
    ASSERT_EQ(search_result.unity_topK_, search_info.topk_);
}

// Test search iterator on nullable vector field with all null vectors
TEST(test_chunk_segment, TestSearchIteratorOnSealedWithAllNullVectors) {
    int dim = 16;
    int chunk_num = 2;
    int chunk_size = 100;

    DeferRelease defer;

    int total_row_count = chunk_num * chunk_size;
    int bitset_size = (total_row_count + 7) / 8;

    auto schema = std::make_shared<Schema>();
    auto fakevec_id = schema->AddDebugField(
        "fakevec", DataType::VECTOR_FLOAT, dim, knowhere::metric::L2, true);

    auto field_meta = schema->operator[](fakevec_id);

    std::vector<std::unique_ptr<Chunk>> chunks;
    std::vector<int64_t> num_rows_per_chunk;

    for (int i = 0; i < chunk_num; i++) {
        num_rows_per_chunk.push_back(chunk_size);

        int null_bitmap_bytes = (chunk_size + 7) / 8;
        int vector_data_size = chunk_size * dim * sizeof(float);
        int buf_size = null_bitmap_bytes + vector_data_size;

        char* buf = new char[buf_size];
        defer.AddDefer([buf]() { delete[] buf; });

        // All vectors are null
        std::fill(buf, buf + null_bitmap_bytes, 0);
        std::fill(buf + null_bitmap_bytes, buf + buf_size, 0);

        auto chunk_mmap_guard =
            std::make_shared<ChunkMmapGuard>(nullptr, 0, "");
        chunks.emplace_back(
            std::make_unique<FixedWidthChunk>(chunk_size,
                                              dim,
                                              buf,
                                              buf_size,
                                              sizeof(float),
                                              true,
                                              chunk_mmap_guard));
    }

    auto translator = std::make_unique<TestChunkTranslator>(
        num_rows_per_chunk, "", std::move(chunks));
    auto slot =
        cachinglayer::Manager::GetInstance().CreateCacheSlot<milvus::Chunk>(
            std::move(translator), nullptr);
    auto column = std::make_shared<ChunkedColumn>(std::move(slot), field_meta);

    // Build valid row ids to initialize offset_mapping for nullable vectors
    column->BuildValidRowIds(nullptr);

    SearchInfo search_info;
    auto search_conf = knowhere::Json{
        {knowhere::meta::METRIC_TYPE, knowhere::metric::L2},
    };
    search_info.search_params_ = search_conf;
    search_info.field_id_ = fakevec_id;
    search_info.metric_type_ = knowhere::metric::L2;
    search_info.topk_ = 10;
    // Enable iterator_v2
    search_info.iterator_v2_info_ = SearchIteratorV2Info{"", 10};

    uint8_t* bitset_data = new uint8_t[bitset_size];
    defer.AddDefer([bitset_data]() { delete[] bitset_data; });
    std::fill(bitset_data, bitset_data + bitset_size, 0);
    BitsetView bv(bitset_data, total_row_count);

    std::vector<float> query_data(dim);
    for (int i = 0; i < dim; i++) {
        query_data[i] = static_cast<float>(i) / dim;
    }
    auto index_info = std::map<std::string, std::string>{};
    SearchResult search_result;
    milvus::OpContext op_context;

    // This should NOT crash - search iterator with all null vectors
    query::SearchOnSealedColumn(*schema,
                                column.get(),
                                search_info,
                                index_info,
                                query_data.data(),
                                nullptr,
                                1,
                                total_row_count,
                                bv,
                                &op_context,
                                search_result);

    // Verify empty results
    ASSERT_EQ(search_result.seg_offsets_.size(), search_info.topk_);
    for (auto& offset : search_result.seg_offsets_) {
        ASSERT_EQ(offset, INVALID_SEG_OFFSET);
    }
}

// Test search iterator on nullable vector field with partial null vectors.
// This test verifies:
// 1. CachedSearchIterator uses valid_count_per_chunk (not total row count)
//    as chunk_size, preventing out-of-bounds reads
// 2. Knowhere BF receives each chunk's physical->logical id window and returns
//    logical offsets directly.
TEST(test_chunk_segment, TestSearchIteratorOnSealedWithPartialNullVectors) {
    int dim = 16;
    int chunk_num = 2;
    int chunk_rows = 100;      // logical rows per chunk
    int valid_per_chunk = 50;  // even rows valid, odd null

    DeferRelease defer;

    int total_row_count = chunk_num * chunk_rows;
    int total_valid = chunk_num * valid_per_chunk;
    int bitset_size = (total_row_count + 7) / 8;

    auto schema = std::make_shared<Schema>();
    auto fakevec_id = schema->AddDebugField(
        "fakevec", DataType::VECTOR_FLOAT, dim, knowhere::metric::L2, true);

    auto field_meta = schema->operator[](fakevec_id);
    ASSERT_TRUE(field_meta.is_nullable());

    // Generate base vectors for valid rows only
    auto base_schema = std::make_shared<Schema>();
    base_schema->AddDebugField(
        "fakevec", DataType::VECTOR_FLOAT, dim, knowhere::metric::L2);
    auto base_dataset = segcore::DataGen(base_schema, total_valid);
    auto base_data = base_dataset.get_col<float>(
        base_schema->get_field_id(FieldName("fakevec")));

    std::vector<std::unique_ptr<Chunk>> chunks;
    std::vector<int64_t> num_rows_per_chunk;
    // Track which logical rows are valid for verification
    std::vector<bool> valid_rows(total_row_count, false);

    for (int i = 0; i < chunk_num; i++) {
        num_rows_per_chunk.push_back(chunk_rows);

        int null_bitmap_bytes = (chunk_rows + 7) / 8;
        // Data section: only valid vectors stored contiguously
        // (matching NullableVectorChunkWriter behavior)
        int vector_data_size = valid_per_chunk * dim * sizeof(float);
        int buf_size = null_bitmap_bytes + vector_data_size;

        char* buf = new char[buf_size];
        defer.AddDefer([buf]() { delete[] buf; });

        // Set null bitmap: even rows valid, odd rows null (50% null)
        std::fill(buf, buf + null_bitmap_bytes, 0);
        for (int j = 0; j < chunk_rows; j++) {
            if (j % 2 == 0) {
                // Set bit to 1 (valid)
                buf[j >> 3] |= (1 << (j & 0x07));
                valid_rows[i * chunk_rows + j] = true;
            }
        }

        // Copy valid vectors contiguously into data section
        memcpy(buf + null_bitmap_bytes,
               base_data.data() + i * valid_per_chunk * dim,
               vector_data_size);

        auto chunk_mmap_guard =
            std::make_shared<ChunkMmapGuard>(nullptr, 0, "");
        chunks.emplace_back(
            std::make_unique<FixedWidthChunk>(chunk_rows,
                                              dim,
                                              buf,
                                              buf_size,
                                              sizeof(float),
                                              true,
                                              chunk_mmap_guard));
    }

    auto translator = std::make_unique<TestChunkTranslator>(
        num_rows_per_chunk, "", std::move(chunks));
    auto slot =
        cachinglayer::Manager::GetInstance().CreateCacheSlot<milvus::Chunk>(
            std::move(translator), nullptr);
    auto column = std::make_shared<ChunkedColumn>(std::move(slot), field_meta);

    // Build valid row ids to initialize offset_mapping
    column->BuildValidRowIds(nullptr);

    const auto& offset_mapping = column->GetOffsetMapping();
    ASSERT_TRUE(offset_mapping.IsEnabled());
    // 50% valid: 50 per chunk * 2 chunks = 100
    ASSERT_EQ(offset_mapping.GetValidCount(), total_valid);

    for (int i = 0; i < chunk_num; i++) {
        ASSERT_EQ(column->GetValidCountInChunk(i), valid_per_chunk);
    }

    SearchInfo search_info;
    auto search_conf = knowhere::Json{
        {knowhere::meta::METRIC_TYPE, knowhere::metric::L2},
    };
    search_info.search_params_ = search_conf;
    search_info.field_id_ = fakevec_id;
    search_info.metric_type_ = knowhere::metric::L2;
    search_info.topk_ = 10;
    // Enable iterator_v2 to exercise CachedSearchIterator path
    search_info.iterator_v2_info_ = SearchIteratorV2Info{"", 10};

    uint8_t* bitset_data = new uint8_t[bitset_size];
    defer.AddDefer([bitset_data]() { delete[] bitset_data; });
    std::fill(bitset_data, bitset_data + bitset_size, 0);
    BitsetView bv(bitset_data, total_row_count);

    // Use a valid vector as query
    std::vector<float> query_data(base_data.begin(), base_data.begin() + dim);
    auto index_info = std::map<std::string, std::string>{};
    SearchResult search_result;
    milvus::OpContext op_context;

    query::SearchOnSealedColumn(*schema,
                                column.get(),
                                search_info,
                                index_info,
                                query_data.data(),
                                nullptr,
                                1,
                                total_row_count,
                                bv,
                                &op_context,
                                search_result);

    ASSERT_EQ(search_result.seg_offsets_.size(), search_info.topk_);
    ASSERT_EQ(search_result.distances_.size(), search_info.topk_);

    // Verify returned offsets are logical offsets (in [0, total_row_count))
    // and correspond to valid (non-null) rows
    int valid_count = 0;
    for (auto& offset : search_result.seg_offsets_) {
        if (offset == INVALID_SEG_OFFSET) {
            continue;
        }
        valid_count++;
        // Offset must be a logical offset in valid range
        ASSERT_GE(offset, 0);
        ASSERT_LT(offset, total_row_count);
        // Offset must refer to a valid (non-null) row
        ASSERT_TRUE(valid_rows[offset])
            << "offset " << offset << " should be a valid (non-null) row";
    }
    // We should get some valid results
    ASSERT_GT(valid_count, 0);

    // Test brute force (non-iterator) path for comparison
    SearchInfo search_info_bf = search_info;
    search_info_bf.iterator_v2_info_ = std::nullopt;
    SearchResult bf_result;
    query::SearchOnSealedColumn(*schema,
                                column.get(),
                                search_info_bf,
                                index_info,
                                query_data.data(),
                                nullptr,
                                1,
                                total_row_count,
                                bv,
                                &op_context,
                                bf_result);

    // Both paths should return the same offsets (same ordering)
    ASSERT_EQ(search_result.seg_offsets_.size(), bf_result.seg_offsets_.size());
    for (size_t i = 0; i < search_result.seg_offsets_.size(); i++) {
        EXPECT_EQ(search_result.seg_offsets_[i], bf_result.seg_offsets_[i])
            << "Mismatch at index " << i;
    }
}

class TestChunkSegment : public testing::TestWithParam<bool> {
 protected:
    void
    SetUp() override {
        bool pk_is_string = GetParam();
        auto schema = segcore::GenChunkedSegmentTestSchema(pk_is_string);
        segment = segcore::CreateSealedSegment(
            schema,
            nullptr,
            -1,
            segcore::SegcoreConfig::default_config(),
            true);
        test_data_count = 10000;

        std::vector<FieldId> field_ids = {
            schema->get_field_id(FieldName("int64")),
            schema->get_field_id(FieldName("pk")),
            TimestampFieldID,
            schema->get_field_id(FieldName("string1")),
            schema->get_field_id(FieldName("string2"))};
        fields = {{"int64", schema->get_field_id(FieldName("int64"))},
                  {"pk", schema->get_field_id(FieldName("pk"))},
                  {"ts", TimestampFieldID},
                  {"string1", schema->get_field_id(FieldName("string1"))},
                  {"string2", schema->get_field_id(FieldName("string2"))}};

        int start_id = 0;
        chunk_num = 2;

        std::vector<std::string> str_data;
        for (int i = 0; i < test_data_count * chunk_num; i++) {
            str_data.push_back("test" + std::to_string(i));
        }
        std::sort(str_data.begin(), str_data.end());

        auto cm = milvus::storage::RemoteChunkManagerSingleton::GetInstance()
                      .GetRemoteChunkManager();

        std::unordered_map<FieldId, std::vector<FieldDataPtr>> field_data_map;

        // generate data
        for (int chunk_id = 0; chunk_id < chunk_num;
             chunk_id++, start_id += test_data_count) {
            std::vector<int64_t> test_data(test_data_count);
            std::iota(test_data.begin(), test_data.end(), start_id);

            for (int i = 0; i < field_ids.size(); i++) {
                // if i < 3, this is system field, thus must be int64.
                // other fields include a pk field and 2 string fields. pk field is string if pk_is_string is true.
                auto datatype =
                    i < 3 && (field_ids[i] !=
                                  schema->get_field_id(FieldName("pk")) ||
                              !pk_is_string)
                        ? DataType::INT64
                        : DataType::VARCHAR;
                FieldDataPtr field_data{nullptr};

                if (datatype == DataType::INT64) {
                    field_data =
                        std::make_shared<FieldData<int64_t>>(datatype, false);
                    field_data->FillFieldData(test_data.data(),
                                              test_data_count);
                } else {
                    field_data = std::make_shared<FieldData<std::string>>(
                        datatype, false);
                    field_data->FillFieldData(str_data.data() + start_id,
                                              test_data_count);
                }
                auto fid = field_ids[i];
                field_data_map[fid].push_back(field_data);
            }
        }
        for (auto& [fid, field_datas] : field_data_map) {
            auto load_info = PrepareSingleFieldInsertBinlog(kCollectionID,
                                                            kPartitionID,
                                                            kSegmentID,
                                                            fid.get(),
                                                            field_datas,
                                                            cm);
            segment->LoadFieldData(load_info);
        }
    }

    segcore::SegmentSealedUPtr segment;
    int chunk_num;
    int test_data_count;
    std::unordered_map<std::string, FieldId> fields;
};

INSTANTIATE_TEST_SUITE_P(TestChunkSegment, TestChunkSegment, testing::Bool());

TEST_P(TestChunkSegment, TestSkipNextTermExpr) {
    bool pk_is_string = GetParam();
    // only need to test int64 case
    if (pk_is_string) {
        return;
    }

    // test segment with 2 chunks and expr is: int64 >= 10000 and pk in (10001, 10002, 10003, 10004, 10005)
    proto::plan::GenericValue v1;
    v1.set_int64_val(10000);
    auto first_expr = std::make_shared<expr::UnaryRangeFilterExpr>(
        expr::ColumnInfo(fields.at("int64"), DataType::INT64),
        proto::plan::OpType::GreaterEqual,
        v1);

    std::vector<proto::plan::GenericValue> v2;
    for (int i = 1; i <= 5; ++i) {
        proto::plan::GenericValue v;
        v.set_int64_val(i + 10000);
        v2.push_back(v);
    }
    auto second_expr = std::make_shared<expr::TermFilterExpr>(
        expr::ColumnInfo(fields.at("pk"), DataType::INT64), v2);
    auto and_expr = std::make_shared<expr::LogicalBinaryExpr>(
        expr::LogicalBinaryExpr::OpType::And, first_expr, second_expr);
    auto plan =
        std::make_shared<plan::FilterBitsNode>(DEFAULT_PLANNODE_ID, and_expr);
    auto final = query::ExecuteQueryExpr(
        plan, segment.get(), chunk_num * test_data_count, MAX_TIMESTAMP);
    ASSERT_EQ(5, final.count());
    for (int i = 10001; i <= 10005; ++i) {
        ASSERT_EQ(true, final[i]) << "i: " << i;
    }
}

TEST_P(TestChunkSegment, TestTermExpr) {
    bool pk_is_string = GetParam();
    // query int64 expr
    std::vector<proto::plan::GenericValue> filter_data;
    for (int i = 1; i <= 10; ++i) {
        proto::plan::GenericValue v;
        v.set_int64_val(i);
        filter_data.push_back(v);
    }
    auto term_filter_expr = std::make_shared<expr::TermFilterExpr>(
        expr::ColumnInfo(fields.at("int64"), DataType::INT64), filter_data);
    BitsetType final;
    auto plan = std::make_shared<plan::FilterBitsNode>(DEFAULT_PLANNODE_ID,
                                                       term_filter_expr);
    final = query::ExecuteQueryExpr(
        plan, segment.get(), chunk_num * test_data_count, MAX_TIMESTAMP);
    ASSERT_EQ(10, final.count());

    std::vector<proto::plan::GenericValue> filter_str_data;
    for (int i = 1; i <= 10; ++i) {
        proto::plan::GenericValue v;
        v.set_string_val("test" + std::to_string(i));
        filter_str_data.push_back(v);
    }
    // query pk expr
    auto pk_term_filter_expr = std::make_shared<expr::TermFilterExpr>(
        expr::ColumnInfo(fields.at("pk"),
                         pk_is_string ? DataType::VARCHAR : DataType::INT64),
        pk_is_string ? filter_str_data : filter_data);
    plan = std::make_shared<plan::FilterBitsNode>(DEFAULT_PLANNODE_ID,
                                                  pk_term_filter_expr);
    final = query::ExecuteQueryExpr(
        plan, segment.get(), chunk_num * test_data_count, MAX_TIMESTAMP);
    ASSERT_EQ(10, final.count());

    // query pk in second chunk
    std::vector<proto::plan::GenericValue> filter_data2;
    proto::plan::GenericValue v;
    if (pk_is_string) {
        v.set_string_val("test" + std::to_string(test_data_count + 1));
    } else {
        v.set_int64_val(test_data_count + 1);
    }
    filter_data2.push_back(v);

    pk_term_filter_expr = std::make_shared<expr::TermFilterExpr>(
        expr::ColumnInfo(fields.at("pk"),
                         pk_is_string ? DataType::VARCHAR : DataType::INT64),
        filter_data2);
    plan = std::make_shared<plan::FilterBitsNode>(DEFAULT_PLANNODE_ID,
                                                  pk_term_filter_expr);
    final = query::ExecuteQueryExpr(
        plan, segment.get(), chunk_num * test_data_count, MAX_TIMESTAMP);
    ASSERT_EQ(1, final.count());
}

TEST_P(TestChunkSegment, TestCompareExpr) {
    srand(time(NULL));
    bool pk_is_string = GetParam();
    DataType pk_data_type = pk_is_string ? DataType::VARCHAR : DataType::INT64;
    auto expr = std::make_shared<expr::CompareExpr>(
        pk_is_string ? fields.at("string1") : fields.at("int64"),
        fields.at("pk"),
        pk_data_type,
        pk_data_type,
        proto::plan::OpType::Equal);
    auto plan =
        std::make_shared<plan::FilterBitsNode>(DEFAULT_PLANNODE_ID, expr);
    BitsetType final = query::ExecuteQueryExpr(
        plan, segment.get(), chunk_num * test_data_count, MAX_TIMESTAMP);
    ASSERT_EQ(chunk_num * test_data_count, final.count());

    expr = std::make_shared<expr::CompareExpr>(fields.at("string1"),
                                               fields.at("string2"),
                                               DataType::VARCHAR,
                                               DataType::VARCHAR,
                                               proto::plan::OpType::Equal);
    plan = std::make_shared<plan::FilterBitsNode>(DEFAULT_PLANNODE_ID, expr);
    final = query::ExecuteQueryExpr(
        plan, segment.get(), chunk_num * test_data_count, MAX_TIMESTAMP);
    ASSERT_EQ(chunk_num * test_data_count, final.count());

    // test with inverted index
    auto fid = fields.at("int64");
    std::vector<int64_t> data(test_data_count * chunk_num);
    for (int i = 0; i < chunk_num; i++) {
        auto pw = segment->chunk_data<int64_t>(nullptr, fid, i);
        auto d = pw.get();
        std::copy(d.data(),
                  d.data() + test_data_count,
                  data.begin() + i * test_data_count);
    }

    auto opened =
        test::consumer::BuildScalarReader<int64_t>(fid,
                                                   DataType::INT64,
                                                   index::INVERTED_INDEX_TYPE,
                                                   data.size(),
                                                   data.data());
    auto load_index_info = test::consumer::MakeLoadIndexInfo(
        std::move(opened), DataType::INT64, fid.get());
    segment->LoadIndex(load_index_info);

    expr = std::make_shared<expr::CompareExpr>(
        pk_is_string ? fields.at("string1") : fields.at("int64"),
        fields.at("pk"),
        pk_data_type,
        pk_data_type,
        proto::plan::OpType::Equal);
    plan = std::make_shared<plan::FilterBitsNode>(DEFAULT_PLANNODE_ID, expr);
    final = query::ExecuteQueryExpr(
        plan, segment.get(), chunk_num * test_data_count, MAX_TIMESTAMP);
    ASSERT_EQ(chunk_num * test_data_count, final.count());
}

// Search and Retrieve hold the shared side of the segment mutex for the whole
// call. Loading a scalar index must not wait for it: with reads that overlap
// in time the shared side is never free.
TEST_P(TestChunkSegment, LoadScalarIndexDoesNotWaitForReaders) {
    auto fid = fields.at("int64");
    std::vector<int64_t> data(test_data_count * chunk_num);
    for (int i = 0; i < chunk_num; i++) {
        auto pw = segment->chunk_data<int64_t>(nullptr, fid, i);
        auto d = pw.get();
        std::copy(d.data(),
                  d.data() + test_data_count,
                  data.begin() + i * test_data_count);
    }
    auto opened =
        test::consumer::BuildScalarReader<int64_t>(fid,
                                                   DataType::INT64,
                                                   index::INVERTED_INDEX_TYPE,
                                                   data.size(),
                                                   data.data());
    auto load_index_info = test::consumer::MakeLoadIndexInfo(
        std::move(opened), DataType::INT64, fid.get());

    auto* sealed =
        dynamic_cast<segcore::ChunkedSegmentSealedImpl*>(segment.get());
    ASSERT_NE(sealed, nullptr);

    auto reader_lock = sealed->TestAcquireSharedLock();
    auto loaded = std::async(std::launch::async,
                             [&] { segment->LoadIndex(load_index_info); });
    auto status = loaded.wait_for(std::chrono::seconds(10));
    // Release the reader before the assertion, so that a LoadIndex that waits
    // for the lock can return and the future can be destroyed.
    reader_lock.unlock();
    ASSERT_EQ(status, std::future_status::ready)
        << "LoadIndex waited for a reader of the segment mutex";
    loaded.get();
    ASSERT_TRUE(segment->HasIndex(fid));
}

TEST_P(TestChunkSegment, TestPkRange) {
    using namespace milvus::segcore;
    using namespace milvus::test::consumer;
    bool pk_is_string = GetParam();
    auto segment_impl =
        dynamic_cast<segcore::ChunkedSegmentSealedImpl*>(segment.get());
    ASSERT_NE(segment_impl, nullptr);

    // Test cases for sorted PK
    BitsetType bitset_sorted(chunk_num * test_data_count);
    BitsetTypeView bitset_sorted_view(bitset_sorted);

    // Test Equal operation
    if (pk_is_string) {
        segment_impl->pk_range(nullptr,
                               proto::plan::OpType::Equal,
                               PkType("test1"),
                               bitset_sorted_view);
        EXPECT_EQ(1, bitset_sorted_view.count());
    } else {
        segment_impl->pk_range(
            nullptr, proto::plan::OpType::Equal, PkType(1), bitset_sorted_view);
        EXPECT_EQ(1, bitset_sorted_view.count());
    }

    // Test LessEqual operation
    bitset_sorted.reset();
    if (pk_is_string) {
        segment_impl->pk_range(nullptr,
                               proto::plan::OpType::LessEqual,
                               PkType("test100"),
                               bitset_sorted_view);
        // only 'test0', 'test1', 'test10' are less than 'test100'
        EXPECT_EQ(bitset_sorted_view.count(), 4);
    } else {
        segment_impl->pk_range(nullptr,
                               proto::plan::OpType::LessEqual,
                               PkType(100),
                               bitset_sorted_view);
        EXPECT_EQ(bitset_sorted_view.count(), 101);
    }

    bitset_sorted.reset();
    if (pk_is_string) {
        segment_impl->pk_range(nullptr,
                               proto::plan::OpType::Equal,
                               PkType(std::string("non_existent_pk")),
                               bitset_sorted_view);
        EXPECT_EQ(0, bitset_sorted_view.count());
    } else {
        segment_impl->pk_range(nullptr,
                               proto::plan::OpType::Equal,
                               PkType(int64_t(999999)),
                               bitset_sorted_view);
        EXPECT_EQ(0, bitset_sorted_view.count());
    }
}

TEST(TestTTLFieldFilter, TestMaskWithTTLField) {
    using namespace milvus::segcore;
    using namespace milvus::test::consumer;

    auto schema = std::make_shared<Schema>();
    auto pk_fid = schema->AddDebugField("pk", DataType::INT64, false);
    schema->AddField(FieldName("ts"),
                     TimestampFieldID,
                     DataType::INT64,
                     false,
                     std::nullopt);
    auto ttl_fid =
        schema->AddDebugField("ttl_field", DataType::TIMESTAMPTZ, false);
    schema->set_primary_field_id(pk_fid);
    schema->set_ttl_field_id(ttl_fid);

    auto segment = CreateSealedSegment(
        schema, nullptr, -1, SegcoreConfig::default_config(), true);

    int test_data_count = 100;
    auto cm = milvus::storage::RemoteChunkManagerSingleton::GetInstance()
                  .GetRemoteChunkManager();

    std::vector<int64_t> pk_data(test_data_count);
    std::iota(pk_data.begin(), pk_data.end(), 0);

    uint64_t base_ts = 1000000000ULL << 18;
    std::vector<int64_t> ts_data(test_data_count);
    for (int i = 0; i < test_data_count; i++) {
        ts_data[i] = static_cast<int64_t>(base_ts + i);
    }

    uint64_t base_physical_us = (base_ts >> 18) * 1000;
    std::vector<int64_t> ttl_data(test_data_count);
    for (int i = 0; i < test_data_count; i++) {
        if (i < test_data_count / 2) {
            ttl_data[i] = static_cast<int64_t>(base_physical_us - 10);
        } else {
            ttl_data[i] = static_cast<int64_t>(base_physical_us + 10);
        }
    }

    {
        auto field_data =
            std::make_shared<FieldData<int64_t>>(DataType::INT64, false);
        field_data->FillFieldData(pk_data.data(), test_data_count);
        std::vector<FieldDataPtr> field_datas = {field_data};
        auto load_info = PrepareSingleFieldInsertBinlog(kCollectionID,
                                                        kPartitionID,
                                                        kSegmentID,
                                                        pk_fid.get(),
                                                        field_datas,
                                                        cm);
        segment->LoadFieldData(load_info);
    }

    {
        auto field_data =
            std::make_shared<FieldData<int64_t>>(DataType::INT64, false);
        field_data->FillFieldData(ts_data.data(), test_data_count);
        std::vector<FieldDataPtr> field_datas = {field_data};
        auto load_info = PrepareSingleFieldInsertBinlog(kCollectionID,
                                                        kPartitionID,
                                                        kSegmentID,
                                                        TimestampFieldID.get(),
                                                        field_datas,
                                                        cm);
        segment->LoadFieldData(load_info);
    }

    {
        auto field_data =
            std::make_shared<FieldData<int64_t>>(DataType::TIMESTAMPTZ, false);
        field_data->FillFieldData(ttl_data.data(), test_data_count);
        std::vector<FieldDataPtr> field_datas = {field_data};
        auto load_info = PrepareSingleFieldInsertBinlog(kCollectionID,
                                                        kPartitionID,
                                                        kSegmentID,
                                                        ttl_fid.get(),
                                                        field_datas,
                                                        cm);
        segment->LoadFieldData(load_info);
    }

    // Test TTL field filtering using CompileExpressions pathway
    Timestamp query_ts = base_ts + test_data_count;
    int64_t active_count = segment->get_active_count(query_ts);

    // Create an expression list with AlwaysTrueExpr - CompileExpressions will
    // automatically add TTL field filtering expression
    auto always_true_expr = std::make_shared<expr::AlwaysTrueExpr>();
    auto plan = std::make_shared<plan::FilterBitsNode>(DEFAULT_PLANNODE_ID,
                                                       always_true_expr);

    // Execute query expression - this will trigger CompileExpressions which
    // automatically adds TTL field filtering expression
    BitsetType bitset = query::ExecuteQueryExpr(
        plan, segment.get(), active_count, query_ts, schema);

    // Note: ExecuteQueryExpr already flips the bitset, so bitset[i] = true
    // means the row matches (not expired), bitset[i] = false means expired
    BitsetTypeView bitset_view(bitset);

    // Verify results:
    // After ExecuteQueryExpr, bitset[i] = true means row matches (not expired)
    // bitset[i] = false means row is filtered out (expired)
    // - i < test_data_count / 2: expired (TTL < current time), should be expired (bitset_view[i] = false)
    // - i >= test_data_count / 2: not expired, should NOT be expired (bitset_view[i] = true)
    int expired_count = 0;
    for (int i = 0; i < test_data_count; i++) {
        if (!bitset_view[i]) {
            expired_count++;
        }
    }

    EXPECT_EQ(expired_count, test_data_count / 2);
    for (int i = 0; i < test_data_count / 2; i++) {
        EXPECT_FALSE(bitset_view[i]) << "Row " << i << " should be expired";
    }
    for (int i = test_data_count / 2; i < test_data_count; i++) {
        EXPECT_TRUE(bitset_view[i]) << "Row " << i << " should not be expired";
    }
}

TEST(TestTTLFieldFilter, TestMaskWithNullableTTLField) {
    using namespace milvus::segcore;
    using namespace milvus::test::consumer;

    auto schema = std::make_shared<Schema>();
    auto pk_fid = schema->AddDebugField("pk", DataType::INT64, false);
    schema->AddField(FieldName("ts"),
                     TimestampFieldID,
                     DataType::INT64,
                     false,
                     std::nullopt);
    auto ttl_fid =
        schema->AddDebugField("ttl_field", DataType::TIMESTAMPTZ, true);
    schema->set_primary_field_id(pk_fid);
    schema->set_ttl_field_id(ttl_fid);

    auto segment = CreateSealedSegment(
        schema, nullptr, -1, SegcoreConfig::default_config(), true);

    int test_data_count = 100;
    auto cm = milvus::storage::RemoteChunkManagerSingleton::GetInstance()
                  .GetRemoteChunkManager();

    std::vector<int64_t> pk_data(test_data_count);
    std::iota(pk_data.begin(), pk_data.end(), 0);

    uint64_t base_ts = 1000000000ULL << 18;
    std::vector<int64_t> ts_data(test_data_count);
    for (int i = 0; i < test_data_count; i++) {
        ts_data[i] = static_cast<int64_t>(base_ts + i);
    }

    uint64_t base_physical_us = (base_ts >> 18) * 1000;
    std::vector<int64_t> ttl_data(test_data_count);
    // Arrow validity bitmap uses 1 bit per value (LSB-first within each byte).
    std::vector<uint8_t> valid_data((test_data_count + 7) / 8, 0);
    for (int i = 0; i < test_data_count; i++) {
        const size_t byte_idx = static_cast<size_t>(i) >> 3;
        const uint8_t bit_mask = static_cast<uint8_t>(1u << (i & 7));
        if (i % 4 == 0) {
            ttl_data[i] = 0;
            valid_data[byte_idx] &= static_cast<uint8_t>(~bit_mask);
        } else if (i % 4 == 1) {
            ttl_data[i] = static_cast<int64_t>(base_physical_us - 10);
            valid_data[byte_idx] |= bit_mask;
        } else {
            ttl_data[i] = static_cast<int64_t>(base_physical_us + 10);
            valid_data[byte_idx] |= bit_mask;
        }
    }

    {
        auto field_data =
            std::make_shared<FieldData<int64_t>>(DataType::INT64, false);
        field_data->FillFieldData(pk_data.data(), test_data_count);
        std::vector<FieldDataPtr> field_datas = {field_data};
        auto load_info = PrepareSingleFieldInsertBinlog(kCollectionID,
                                                        kPartitionID,
                                                        kSegmentID,
                                                        pk_fid.get(),
                                                        field_datas,
                                                        cm);
        segment->LoadFieldData(load_info);
    }

    {
        auto field_data =
            std::make_shared<FieldData<int64_t>>(DataType::INT64, false);
        field_data->FillFieldData(ts_data.data(), test_data_count);
        std::vector<FieldDataPtr> field_datas = {field_data};
        auto load_info = PrepareSingleFieldInsertBinlog(kCollectionID,
                                                        kPartitionID,
                                                        kSegmentID,
                                                        TimestampFieldID.get(),
                                                        field_datas,
                                                        cm);
        segment->LoadFieldData(load_info);
    }

    {
        auto field_data =
            std::make_shared<FieldData<int64_t>>(DataType::TIMESTAMPTZ, true);
        field_data->FillFieldData(
            ttl_data.data(), valid_data.data(), test_data_count, 0);
        std::vector<FieldDataPtr> field_datas = {field_data};
        auto load_info = PrepareSingleFieldInsertBinlog(kCollectionID,
                                                        kPartitionID,
                                                        kSegmentID,
                                                        ttl_fid.get(),
                                                        field_datas,
                                                        cm);
        segment->LoadFieldData(load_info);
    }

    // Test TTL field filtering using CompileExpressions pathway
    Timestamp query_ts = base_ts + test_data_count;
    int64_t active_count = segment->get_active_count(query_ts);

    // Create an expression list with AlwaysTrueExpr - CompileExpressions will
    // automatically add TTL field filtering expression
    auto always_true_expr = std::make_shared<expr::AlwaysTrueExpr>();
    auto plan = std::make_shared<plan::FilterBitsNode>(DEFAULT_PLANNODE_ID,
                                                       always_true_expr);

    // Execute query expression - this will trigger CompileExpressions which
    // automatically adds TTL field filtering expression
    BitsetType bitset = query::ExecuteQueryExpr(
        plan, segment.get(), active_count, query_ts, schema);

    // Note: ExecuteQueryExpr already flips the bitset, so bitset[i] = true
    // means the row matches (not expired), bitset[i] = false means expired
    BitsetTypeView bitset_view(bitset);

    // Verify results:
    // After ExecuteQueryExpr, bitset[i] = true means row matches (not expired)
    // bitset[i] = false means row is filtered out (expired)
    // - i % 4 == 0: null, should NOT be expired (bitset_view[i] = true)
    // - i % 4 == 1: expired (TTL < current time), should be expired (bitset_view[i] = false)
    // - i % 4 == 2 or 3: not expired, should NOT be expired (bitset_view[i] = true)
    int expired_count = 0;
    for (int i = 0; i < test_data_count; i++) {
        if (i % 4 == 0) {
            // Null value should not be expired (should match)
            EXPECT_TRUE(bitset_view[i])
                << "Row " << i << " (null) should not be expired";
        } else if (i % 4 == 1) {
            // Should be expired (should be filtered out)
            EXPECT_FALSE(bitset_view[i]) << "Row " << i << " should be expired";
            expired_count++;
        } else {
            // Should not be expired (should match)
            EXPECT_TRUE(bitset_view[i])
                << "Row " << i << " should not be expired";
        }
    }

    EXPECT_EQ(expired_count, test_data_count / 4);
}

namespace {

// Writes one Arrow list<int64> column per Vortex file. A nullopt row is a NULL
// row, a nullopt element a NULL element.
using VortexInt64ListRow = std::optional<std::vector<std::optional<int64_t>>>;

std::shared_ptr<arrow::Array>
BuildVortexInt64ListArray(const std::vector<VortexInt64ListRow>& rows) {
    auto values = std::make_shared<arrow::Int64Builder>();
    arrow::ListBuilder builder(arrow::default_memory_pool(), values);
    for (const auto& row : rows) {
        if (!row.has_value()) {
            EXPECT_TRUE(builder.AppendNull().ok());
            continue;
        }
        EXPECT_TRUE(builder.Append().ok());
        for (const auto& value : *row) {
            if (value.has_value()) {
                EXPECT_TRUE(values->Append(*value).ok());
            } else {
                EXPECT_TRUE(values->AppendNull().ok());
            }
        }
    }
    std::shared_ptr<arrow::Array> array;
    EXPECT_TRUE(builder.Finish(&array).ok());
    return array;
}

// One row of a nested Array<Array<Int64>> with nullable inner arrays and
// leaves.
using VortexInt64NestedRow = std::optional<
    std::vector<std::optional<std::vector<std::optional<int64_t>>>>>;

std::shared_ptr<arrow::Array>
BuildVortexInt64NestedArray(const std::vector<VortexInt64NestedRow>& rows) {
    auto values = std::make_shared<arrow::Int64Builder>();
    auto inner = std::make_shared<arrow::ListBuilder>(
        arrow::default_memory_pool(), values);
    arrow::ListBuilder outer(arrow::default_memory_pool(), inner);
    for (const auto& row : rows) {
        if (!row.has_value()) {
            EXPECT_TRUE(outer.AppendNull().ok());
            continue;
        }
        EXPECT_TRUE(outer.Append().ok());
        for (const auto& element : *row) {
            if (!element.has_value()) {
                EXPECT_TRUE(inner->AppendNull().ok());
                continue;
            }
            EXPECT_TRUE(inner->Append().ok());
            for (const auto& value : *element) {
                if (value.has_value()) {
                    EXPECT_TRUE(values->Append(*value).ok());
                } else {
                    EXPECT_TRUE(values->AppendNull().ok());
                }
            }
        }
    }
    std::shared_ptr<arrow::Array> array;
    EXPECT_TRUE(outer.Finish(&array).ok());
    return array;
}

VortexColumn::FileInfo
WriteArrowVortexFile(const std::filesystem::path& path,
                     FieldId field_id,
                     const std::shared_ptr<arrow::Array>& array,
                     const milvus_storage::api::Properties& properties) {
    auto schema = arrow::schema(
        {arrow::field(std::to_string(field_id.get()), array->type(), true)});
    auto batch = arrow::RecordBatch::Make(schema, array->length(), {array});
    auto fs = std::make_shared<arrow::fs::LocalFileSystem>();
    auto writer_result = milvus_storage::vortex::VortexFileWriter::Open(
        fs,
        schema,
        path.string(),
        std::make_shared<const milvus_storage::api::Properties>(properties));
    EXPECT_TRUE(writer_result.ok()) << writer_result.status().ToString();
    if (!writer_result.ok()) {
        return {};
    }
    auto writer = std::move(writer_result).ValueOrDie();
    EXPECT_TRUE(writer->Write(batch).ok());
    EXPECT_TRUE(writer->Flush().ok());
    auto close_result = writer->Close();
    EXPECT_TRUE(close_result.ok());
    if (!close_result.ok()) {
        return {};
    }
    auto info = std::move(close_result).ValueOrDie();
    info.path = path.string();
    return info;
}

VortexColumn::FileInfo
WriteInt64ListVortexFile(const std::filesystem::path& path,
                         FieldId field_id,
                         const std::vector<VortexInt64ListRow>& rows,
                         const milvus_storage::api::Properties& properties) {
    return WriteArrowVortexFile(
        path, field_id, BuildVortexInt64ListArray(rows), properties);
}

}  // namespace

// A nullable struct with a single-level element-nullable Array<Int64>
// sub-field, loaded as Vortex. Output of the sub-field must read the rows as
// ArrayValueView (native list), including NULL rows and NULL elements.
//   0 [10, NULL, 30]   1 [NULL]   2 NULL row
//   3 [50, NULL]       4 []       5 [60]
TEST(test_chunk_segment, VortexElementNullableArrayOutput) {
    auto schema = std::make_shared<Schema>();
    auto pk = schema->AddDebugField("pk", DataType::INT64);
    schema->set_primary_field_id(pk);
    auto field = schema->AddDebugArrayField("s[arr]",
                                            DataType::INT64,
                                            /*nullable=*/true,
                                            /*element_nullable=*/true);
    const auto& field_meta = (*schema)[field];
    ASSERT_TRUE(field_meta.is_native_list_array());
    ASSERT_TRUE(field_meta.is_nullable());

    constexpr int64_t rows = 6;
    auto data = segcore::DataGen(schema, rows);
    auto segment =
        CreateSealedWithFieldDataLoaded(schema, data, false, {field.get()});
    auto* sealed =
        dynamic_cast<segcore::ChunkedSegmentSealedImpl*>(segment.get());
    ASSERT_NE(sealed, nullptr);

    auto properties = std::make_shared<milvus_storage::api::Properties>();
    (*properties)[PROPERTY_FS_STORAGE_TYPE] = std::string("local");
    (*properties)[PROPERTY_FS_ROOT_PATH] = std::string("/");
    auto dir = std::filesystem::temp_directory_path() /
               ("milvus_segment_vortex_element_nullable_" +
                std::to_string(::getpid()) + "_" +
                std::to_string(reinterpret_cast<uintptr_t>(properties.get())));
    std::filesystem::create_directories(dir);
    auto dir_guard =
        folly::makeGuard([&dir] { std::filesystem::remove_all(dir); });
    auto first = WriteInt64ListVortexFile(
        dir / "first.vx",
        field,
        {std::vector<std::optional<int64_t>>{10, std::nullopt, 30},
         std::vector<std::optional<int64_t>>{std::nullopt},
         std::nullopt},
        *properties);
    auto second = WriteInt64ListVortexFile(
        dir / "second.vx",
        field,
        {std::vector<std::optional<int64_t>>{50, std::nullopt},
         std::vector<std::optional<int64_t>>{},
         std::vector<std::optional<int64_t>>{60}},
        *properties);
    std::vector<std::string> field_names{std::to_string(field.get())};
    auto column_group = std::make_shared<VortexColumnGroup>(
        std::vector<VortexColumn::FileInfo>{first, second},
        properties,
        field_names,
        field_names.size(),
        CacheWarmupPolicy::CacheWarmupPolicy_Disable,
        nullptr);
    auto column = std::make_shared<VortexColumn>(
        field, field_meta, std::to_string(field.get()), column_group);

    auto current = sealed->TestGetPublishedStateSnapshot();
    auto runtime = sealed->TestCloneMutableRuntimeResourceState();
    segcore::ChunkedSegmentSealedImpl::StateDelta initial;
    initial.fields = current->fields;
    initial.load_info = current->load_info;
    initial.runtime = sealed->TestFreezeRuntimeResourceState(runtime);
    initial.commit_ts = current->commit_ts;
    auto staged = sealed->TestBuildNextPublishedState(current, initial);
    segcore::ChunkedSegmentSealedImpl::StateDelta final;
    final.fields = current->fields;
    final.load_info = current->load_info;
    final.commit_ts = current->commit_ts;
    sealed->TestStageLoadFieldDataThenPublish(field,
                                              column,
                                              rows,
                                              DataType::ARRAY,
                                              schema,
                                              runtime,
                                              staged.get(),
                                              current,
                                              final,
                                              [] {});

    const auto captured = segcore::LoadDiffInputState::Capture(
        sealed->TestGetPublishedStateSnapshot().get());
    ASSERT_TRUE(captured.vortex_sources.contains(field));
    EXPECT_EQ(captured.vortex_sources.at(field).file_bytes,
              std::filesystem::file_size(dir / "first.vx") +
                  std::filesystem::file_size(dir / "second.vx"));

    const std::vector<int64_t> offsets{5, 0, 2, 3, 1, 4, 0};
    auto result = segment->bulk_subscript(
        nullptr, field, offsets.data(), static_cast<int64_t>(offsets.size()));
    ASSERT_NE(result, nullptr);
    const auto& row_valid = GetFieldDataRowValidData(*result);
    ASSERT_EQ(row_valid.size(), offsets.size());
    const auto& array_data = result->scalars().array_data();
    EXPECT_EQ(array_data.element_type(), proto::schema::DataType::Int64);
    ASSERT_EQ(array_data.data_size(), offsets.size());

    const std::map<int64_t, std::vector<std::optional<int64_t>>> expected{
        {0, {10, std::nullopt, 30}},
        {1, {std::nullopt}},
        {3, {50, std::nullopt}},
        {4, {}},
        {5, {60}},
    };
    for (size_t i = 0; i < offsets.size(); ++i) {
        const auto row = offsets[i];
        SCOPED_TRACE(row);
        EXPECT_EQ(row_valid[i], row != 2);
        if (row == 2) {
            continue;
        }
        const auto& cell = array_data.data(i);
        const auto& want = expected.at(row);
        ASSERT_EQ(cell.long_data().data_size(), want.size());
        ASSERT_EQ(cell.valid_data_size(), want.size());
        for (size_t j = 0; j < want.size(); ++j) {
            EXPECT_EQ(cell.valid_data(j), want[j].has_value());
            if (want[j].has_value()) {
                EXPECT_EQ(cell.long_data().data(j), *want[j]);
            }
        }
    }
}

// A nested Array<Array<Int64>> struct sub-field with validity at every level,
// loaded as Vortex. Output through Take<ArrayValueView> preserves every level
// of validity as well as unordered and repeated offsets.
//   0 [[1, NULL], NULL, []]   1 NULL row   2 []
//   3 [[NULL], [4, 5]]        4 [[6]]
TEST(test_chunk_segment, VortexNestedArrayOutputMatchesSourceRows) {
    proto::schema::FieldSchema field_schema;
    field_schema.set_name("s[nested]");
    field_schema.set_fieldid(101);
    field_schema.set_data_type(proto::schema::DataType::Array);
    field_schema.set_element_type(proto::schema::DataType::Array);
    field_schema.set_nullable(true);
    field_schema.set_element_nullable(true);
    auto* root = field_schema.mutable_type_schema();
    root->set_nullable(true);
    auto* inner = root->mutable_array_element();
    inner->set_nullable(true);
    auto* leaf = inner->mutable_array_element();
    leaf->set_nullable(true);
    leaf->set_leaf_type(proto::schema::DataType::Int64);

    auto schema = std::make_shared<Schema>();
    auto pk = schema->AddDebugField("pk", DataType::INT64);
    schema->set_primary_field_id(pk);
    auto parsed = FieldMeta::ParseFrom(field_schema);
    const auto field = parsed.get_id();
    ASSERT_NE(field, pk);
    schema->AddField(std::move(parsed));
    const auto& field_meta = (*schema)[field];
    ASSERT_TRUE(field_meta.is_nested_array());
    ASSERT_TRUE(field_meta.has_nullable_array_element());

    // DataGen cannot generate nested Arrays; generate the primary key only.
    auto pk_schema = std::make_shared<Schema>();
    ASSERT_EQ(pk_schema->AddDebugField("pk", DataType::INT64), pk);
    pk_schema->set_primary_field_id(pk);
    constexpr int64_t rows = 5;
    auto data = segcore::DataGen(pk_schema, rows);
    auto segment = CreateSealedWithFieldDataLoaded(schema, data);
    auto* sealed =
        dynamic_cast<segcore::ChunkedSegmentSealedImpl*>(segment.get());
    ASSERT_NE(sealed, nullptr);

    auto properties = std::make_shared<milvus_storage::api::Properties>();
    (*properties)[PROPERTY_FS_STORAGE_TYPE] = std::string("local");
    (*properties)[PROPERTY_FS_ROOT_PATH] = std::string("/");
    auto dir =
        std::filesystem::temp_directory_path() /
        ("milvus_segment_vortex_nested_" + std::to_string(::getpid()) + "_" +
         std::to_string(reinterpret_cast<uintptr_t>(properties.get())));
    std::filesystem::create_directories(dir);
    auto dir_guard =
        folly::makeGuard([&dir] { std::filesystem::remove_all(dir); });
    using Leaf = std::vector<std::optional<int64_t>>;
    using Row = std::vector<std::optional<Leaf>>;
    auto first = WriteArrowVortexFile(
        dir / "first.vx",
        field,
        BuildVortexInt64NestedArray(
            {Row{Leaf{1, std::nullopt}, std::nullopt, Leaf{}}, std::nullopt}),
        *properties);
    auto second = WriteArrowVortexFile(
        dir / "second.vx",
        field,
        BuildVortexInt64NestedArray(
            {Row{}, Row{Leaf{std::nullopt}, Leaf{4, 5}}, Row{Leaf{6}}}),
        *properties);
    std::vector<std::string> field_names{std::to_string(field.get())};
    auto column_group = std::make_shared<VortexColumnGroup>(
        std::vector<VortexColumn::FileInfo>{first, second},
        properties,
        field_names,
        field_names.size(),
        CacheWarmupPolicy::CacheWarmupPolicy_Disable,
        nullptr);
    auto column = std::make_shared<VortexColumn>(
        field, field_meta, std::to_string(field.get()), column_group);

    auto current = sealed->TestGetPublishedStateSnapshot();
    auto runtime = sealed->TestCloneMutableRuntimeResourceState();
    segcore::ChunkedSegmentSealedImpl::StateDelta initial;
    initial.fields = current->fields;
    initial.load_info = current->load_info;
    initial.runtime = sealed->TestFreezeRuntimeResourceState(runtime);
    initial.commit_ts = current->commit_ts;
    auto staged = sealed->TestBuildNextPublishedState(current, initial);
    segcore::ChunkedSegmentSealedImpl::StateDelta final;
    final.fields = current->fields;
    final.load_info = current->load_info;
    final.commit_ts = current->commit_ts;
    sealed->TestStageLoadFieldDataThenPublish(field,
                                              column,
                                              rows,
                                              DataType::ARRAY,
                                              schema,
                                              runtime,
                                              staged.get(),
                                              current,
                                              final,
                                              [] {});

    const std::vector<int64_t> offsets{4, 0, 1, 3, 2, 0};
    auto result = segment->bulk_subscript(
        nullptr, field, offsets.data(), static_cast<int64_t>(offsets.size()));
    ASSERT_NE(result, nullptr);
    const auto& row_valid = GetFieldDataRowValidData(*result);
    ASSERT_EQ(row_valid.size(), offsets.size());
    const auto& array_data = result->scalars().array_data();
    ASSERT_EQ(array_data.data_size(), offsets.size());

    const std::vector<std::optional<Row>> source_rows{
        Row{Leaf{1, std::nullopt}, std::nullopt, Leaf{}},
        std::nullopt,
        Row{},
        Row{Leaf{std::nullopt}, Leaf{4, 5}},
        Row{Leaf{6}}};
    for (size_t i = 0; i < offsets.size(); ++i) {
        SCOPED_TRACE(offsets[i]);
        const auto& source = source_rows[offsets[i]];
        EXPECT_EQ(row_valid[i], source.has_value());
        ScalarFieldProto expected;
        if (source) {
            auto* arrays = expected.mutable_array_data();
            arrays->set_element_type(proto::schema::DataType::Int64);
            for (const auto& inner : *source) {
                expected.add_valid_data(inner.has_value());
                auto* inner_output = arrays->add_data();
                auto* values = inner_output->mutable_long_data();
                if (inner) {
                    for (const auto& value : *inner) {
                        values->add_data(value.value_or(0));
                        inner_output->add_valid_data(value.has_value());
                    }
                }
            }
        }
        EXPECT_EQ(array_data.data(i).SerializeAsString(),
                  expected.SerializeAsString());
    }

    // Row 3: [[NULL], [4, 5]]
    ArrayValue row3(array_data.data(3), field_meta.get_array_type_schema());
    auto view = row3.View();
    ASSERT_FALSE(view.is_null());
    ASSERT_EQ(view.size(), 2);
    auto first_inner = view.array_at(0);
    ASSERT_EQ(first_inner.size(), 1);
    EXPECT_FALSE(first_inner.is_valid(0));
    auto second_inner = view.array_at(1);
    ASSERT_EQ(second_inner.size(), 2);
    EXPECT_EQ(second_inner.get_data_unchecked<int64_t>(0), 4);
    EXPECT_EQ(second_inner.get_data_unchecked<int64_t>(1), 5);
    // Row 0: [[1, NULL], NULL, []]
    ArrayValue row0(array_data.data(1), field_meta.get_array_type_schema());
    auto view0 = row0.View();
    ASSERT_EQ(view0.size(), 3);
    EXPECT_TRUE(view0.is_valid(0));
    EXPECT_FALSE(view0.is_valid(1));
    EXPECT_TRUE(view0.is_valid(2));
    EXPECT_EQ(view0.array_at(0).get_data_unchecked<int64_t>(0), 1);
    EXPECT_FALSE(view0.array_at(0).is_valid(1));
    EXPECT_TRUE(view0.array_at(2).empty());
}

TEST(test_chunk_segment, SearchIteratorV2TiePkOpContextPropagation) {
    auto schema = std::make_shared<Schema>();
    auto pk = schema->AddDebugField("pk", DataType::INT64);
    auto vec = schema->AddDebugField(
        "vec", DataType::VECTOR_FLOAT, 2, knowhere::metric::L2);
    schema->set_primary_field_id(pk);

    auto data = segcore::DataGen(schema, 5);
    const std::array<int64_t, 5> pks = {40, 10, 30, 20, 99};
    for (auto& fd : *data.raw_->mutable_fields_data()) {
        if (fd.field_id() == pk.get()) {
            auto* longs = fd.mutable_scalars()->mutable_long_data();
            longs->Clear();
            longs->mutable_data()->Add(pks.begin(), pks.end());
        } else if (fd.field_id() == vec.get()) {
            auto* floats = fd.mutable_vectors()->mutable_float_vector();
            floats->clear_data();
            for (int i = 0; i < 4; ++i) {
                floats->add_data(1.0f);
                floats->add_data(0.0f);
            }
            floats->add_data(2.0f);
            floats->add_data(0.0f);
        }
    }

    auto segment = CreateSealedWithFieldDataLoaded(schema, data);
    ASSERT_NE(segment, nullptr);

    auto encode_i64_pk = [](int64_t v) {
        std::string s(8, '\0');
        uint64_t u = static_cast<uint64_t>(v);
        for (int i = 7; i >= 0; --i) {
            s[i] = static_cast<char>(u & 0xff);
            u >>= 8;
        }
        return s;
    };

    const std::array<float, 2> query_vec = {1.0f, 0.0f};
    folly::CancellationSource cancel_source;
    milvus::OpContext op_ctx(cancel_source.getToken());
    auto run_page = [&](int64_t batch_size,
                        std::optional<float> last_bound,
                        std::optional<int64_t> last_pk) {
        SearchInfo search_info;
        search_info.field_id_ = vec;
        search_info.metric_type_ = knowhere::metric::L2;
        search_info.topk_ = batch_size;
        search_info.round_decimal_ = -1;
        search_info.search_params_ =
            knowhere::Json{{knowhere::meta::METRIC_TYPE, knowhere::metric::L2}};
        SearchIteratorV2Info v2{"", static_cast<uint32_t>(batch_size)};
        v2.last_bound = last_bound;
        if (last_pk.has_value()) {
            v2.last_primary_key = encode_i64_pk(*last_pk);
            v2.primary_key_type = DataType::INT64;
        }
        search_info.iterator_v2_info_ = v2;
        SearchResult result;
        segment->vector_search(search_info,
                               query_vec.data(),
                               nullptr,
                               1,
                               MAX_TIMESTAMP,
                               BitsetView{},
                               &op_ctx,
                               result);
        return result;
    };

    EXPECT_EQ(run_page(2, std::nullopt, std::nullopt).seg_offsets_,
              (std::vector<int64_t>{1, 3}));
    EXPECT_EQ(run_page(2, 0.0f, 20).seg_offsets_, (std::vector<int64_t>{2, 0}));
    EXPECT_EQ(run_page(2, 0.0f, 40).seg_offsets_,
              (std::vector<int64_t>{4, INVALID_SEG_OFFSET}));
    EXPECT_EQ(run_page(6, std::nullopt, std::nullopt).seg_offsets_,
              (std::vector<int64_t>{1, 3, 2, 0, 4, INVALID_SEG_OFFSET}));

    cancel_source.requestCancellation();
    try {
        run_page(2, std::nullopt, std::nullopt);
        FAIL() << "Expected SegcoreError when OpContext is cancelled";
    } catch (const SegcoreError& e) {
        EXPECT_EQ(e.get_error_code(), ErrorCode::FollyCancel);
    }
}

TEST(PreparedSegmentLoadPlanTest, StalePlanDoesNotReadPayload) {
    using namespace milvus;
    using namespace milvus::segcore;
    auto schema = std::make_shared<Schema>();
    const auto pk = schema->AddDebugField("pk", DataType::INT64);
    schema->set_primary_field_id(pk);
    auto segment = CreateSealedSegment(schema, nullptr, 1);
    auto* sealed = dynamic_cast<ChunkedSegmentSealedImpl*>(segment.get());
    ASSERT_NE(sealed, nullptr);
    proto::segcore::SegmentLoadInfo info;
    info.set_segmentid(1);
    info.set_num_of_rows(10);
    info.set_storageversion(1);
    auto* group = info.add_binlog_paths();
    group->set_fieldid(pk.get());
    auto* log = group->add_binlogs();
    log->set_log_path("/must/not/read/prepared-plan");
    log->set_entries_num(10);
    log->set_memory_size(80);
    sealed->SetLoadInfo(info);
    auto plan = sealed->PrepareLoadPlan(nullptr);
    ASSERT_FALSE(plan->diff.binlogs_to_load.empty());
    CSegmentLoadEstimate estimate{};
    auto status = EstimatePreparedSegmentLoad(plan.get(), {}, &estimate);
    ASSERT_EQ(status.error_code, 0) << status.error_msg;
    // A metadata publication retires the base. The plan must not keep its
    // runtime alive, and a stale Execute must not try the inaccessible file.
    sealed->SetLoadInfo(info);
    EXPECT_TRUE(plan->base.expired());
    EXPECT_FALSE(sealed->ExecuteLoadPlan(nullptr, *plan));
    status = EstimatePreparedSegmentLoad(plan.get(), {}, &estimate);
    ASSERT_NE(status.error_code, 0);
    free(const_cast<char*>(status.error_msg));
    EXPECT_THROW(sealed->ExecuteLoadPlan(nullptr, *plan), SegcoreError);
}

TEST(PreparedSegmentLoadPlanTest, ReopenUsesTargetLayoutIndexMetadata) {
    using namespace milvus;
    using namespace milvus::segcore;
    auto schema = std::make_shared<Schema>();
    const auto pk = schema->AddDebugField("pk", DataType::INT64);
    schema->set_primary_field_id(pk);
    std::map<FieldId, FieldIndexMeta> field_metas;
    field_metas.emplace(pk,
                        FieldIndexMeta(pk, {{"index_type", "STL_SORT"}}, {}));
    auto indexes =
        std::make_shared<CollectionIndexMeta>(1024, std::move(field_metas));
    auto segment = CreateSealedSegment(schema, indexes, 1);
    auto* sealed = dynamic_cast<ChunkedSegmentSealedImpl*>(segment.get());
    ASSERT_NE(sealed, nullptr);
    proto::segcore::SegmentLoadInfo info;
    info.set_segmentid(1);
    info.set_num_of_rows(10);
    info.set_storageversion(1);
    auto* group = info.add_binlog_paths();
    group->set_fieldid(pk.get());
    auto* log = group->add_binlogs();
    log->set_log_path("/must/not/read/prepared-plan");
    log->set_entries_num(10);
    log->set_memory_size(80);
    sealed->SetLoadInfo(info);

    auto layout = std::make_shared<const SealedFieldLayout>(
        schema, LoadScope::FromLegacySchema(*schema));
    auto empty_plan = sealed->PrepareLoadPlan(nullptr, &info, layout);
    EXPECT_EQ(empty_plan->fields->index_meta(), nullptr);

    auto explicit_indexes = std::make_shared<CollectionIndexMeta>(
        2048, std::map<FieldId, FieldIndexMeta>{});
    auto explicit_plan = sealed->PrepareLoadPlan(
        nullptr, &info, layout->WithIndexMeta(explicit_indexes));
    EXPECT_EQ(explicit_plan->fields->index_meta(), explicit_indexes);
}

TEST(PreparedSegmentLoadPlanTest,
     DroppingOnlyRawScalarIndexRestoresDefaultFillPlan) {
    using namespace milvus;
    using namespace milvus::segcore;
    auto schema = std::make_shared<Schema>();
    const auto pk = schema->AddDebugField("pk", DataType::INT64);
    schema->set_primary_field_id(pk);
    const auto evolved =
        schema->AddDebugField("evolved", DataType::INT64, /*nullable=*/true);

    auto segment = CreateSealedSegment(schema, nullptr, 1);
    auto* sealed = dynamic_cast<ChunkedSegmentSealedImpl*>(segment.get());
    ASSERT_NE(sealed, nullptr);

    // Simulate a loaded segment whose schema-evolved field currently has only a
    // single raw-data STL_SORT index (no binlog) and no raw column loaded.
    proto::segcore::SegmentLoadInfo current_info;
    current_info.set_segmentid(1);
    current_info.set_num_of_rows(10);
    current_info.set_storageversion(1);
    auto* pk_group = current_info.add_binlog_paths();
    pk_group->set_fieldid(pk.get());
    auto* pk_log = pk_group->add_binlogs();
    pk_log->set_log_path("/must/not/read/pk");
    pk_log->set_entries_num(10);
    pk_log->set_memory_size(80);
    auto* idx = current_info.add_index_infos();
    idx->set_fieldid(evolved.get());
    idx->set_indexid(5001);
    idx->set_buildid(5001);
    idx->add_index_file_paths("/must/not/read/evolved.idx");
    auto* param = idx->add_index_params();
    param->set_key(milvus::index::INDEX_TYPE);
    param->set_value(milvus::index::ASCENDING_SORT);
    sealed->SetLoadInfo(current_info);

    // Load an eager STL_SORT reader on evolved so existing.ready_index_raw_data
    // records has_raw=true for the field.
    std::vector<int64_t> vals(10, 7);
    auto opened = milvus::test::consumer::BuildScalarReader<int64_t>(
        evolved,
        DataType::INT64,
        milvus::index::ASCENDING_SORT,
        10,
        vals.data());
    auto load_info = milvus::test::consumer::MakeLoadIndexInfo(
        std::move(opened), DataType::INT64, evolved.get());
    load_info.index_id = 5001;
    load_info.load_resource_request.reset();
    sealed->LoadIndex(load_info);
    ASSERT_TRUE(sealed->IndexHasRawData(evolved));
    ASSERT_FALSE(sealed->HasFieldData(evolved));

    // Reopen dropping that only index (1 -> 0): target has no index and no
    // binlog for `evolved`, so PrepareLoadPlan must schedule a real default fill
    // rather than moving `evolved` into default_fields_to_mark_only.
    proto::segcore::SegmentLoadInfo target_info = current_info;
    target_info.clear_index_infos();
    auto plan = sealed->PrepareLoadPlan(nullptr, &target_info, nullptr);
    ASSERT_TRUE(plan->diff.indexes_to_drop.contains(evolved));
    EXPECT_TRUE(std::find(plan->diff.fields_to_fill_default.begin(),
                          plan->diff.fields_to_fill_default.end(),
                          evolved) != plan->diff.fields_to_fill_default.end());
    EXPECT_TRUE(std::find(plan->diff.default_fields_to_mark_only.begin(),
                          plan->diff.default_fields_to_mark_only.end(),
                          evolved) ==
                plan->diff.default_fields_to_mark_only.end());
}

// ---------------------------------------------------------------------------
// One field, several scalar indexes.
//
// A field's indexes live in one inventory keyed by (field, indexID), so a second
// index on a field neither replaces nor hides its sibling. These cases pin the
// container and selection contracts that makes that safe:
//   * two indexes on one field both stay loaded, both are visible as capability
//     metadata, and each one can be pinned on its own;
//   * selection picks by static capability: an exact operator takes the predicate
//     reader, a pattern operator takes the NGRAM candidate, and a field that
//     cannot serve the operator falls back to the raw column;
//   * the field-level "the index provides raw data" flag reports false while a
//     field carries several indexes, so readers fall back to the raw column
//     instead of reverse-looking-up through an index that may have no raw data.
// ---------------------------------------------------------------------------
namespace {

// Installs one already-opened reader under an explicit indexID, so a test can
// decide which index is the field's smallest and which one is loaded second.
milvus::segcore::LoadIndexInfo
MakeMultiIndexLoadInfo(milvus::test::consumer::OpenedIndex opened,
                       DataType field_type,
                       FieldId field_id,
                       int64_t index_id,
                       std::map<std::string, std::string> extra_params = {}) {
    auto info = milvus::test::consumer::MakeLoadIndexInfo(
        std::move(opened), field_type, field_id.get());
    info.index_id = index_id;
    for (auto& [key, value] : extra_params) {
        info.index_params.emplace(std::move(key), std::move(value));
    }
    return info;
}

void
LoadMultiIndex(milvus::segcore::SegmentSealed& segment,
               milvus::test::consumer::OpenedIndex opened,
               DataType field_type,
               FieldId field_id,
               int64_t index_id,
               std::map<std::string, std::string> extra_params = {}) {
    auto info = MakeMultiIndexLoadInfo(std::move(opened),
                                       field_type,
                                       field_id,
                                       index_id,
                                       std::move(extra_params));
    segment.LoadIndex(info);
}

// A segment that records which inventory entry the expression layer pinned, so a
// test can assert the selection decision itself and not only the result rows.
class RecordingScalarIndexSegment
    : public milvus::segcore::ChunkedSegmentSealedImpl {
 public:
    RecordingScalarIndexSegment(SchemaPtr schema, int64_t segment_id)
        : ChunkedSegmentSealedImpl(
              std::move(schema),
              milvus::empty_index_meta,
              milvus::segcore::SegcoreConfig::default_config(),
              segment_id,
              /*is_sorted_by_pk=*/false) {
    }

    index::IIndexReaderBasePtr
    CreateIndexReader(milvus::OpContext* op_ctx,
                      const milvus::segcore::IndexKey& key) const override {
        pinned_keys_.push_back(key);
        return ChunkedSegmentSealedImpl::CreateIndexReader(op_ctx, key);
    }

    // Only the entries the expression layer pinned, in pin order.
    mutable std::vector<milvus::segcore::IndexKey> pinned_keys_;
};

constexpr int64_t kInvertedIndexId = 4001;
constexpr int64_t kNgramIndexId = 4002;

}  // namespace

// T3: two scalar indexes on one field both load, both are reported as loaded,
// and each one can be pinned on its own.
//
// This case used to be named MultiScalarIndexOnSameFieldAsserts and asserted
// that loading a second index on a field trips AssertInfo(!has_index)
// (ChunkedSegmentSealedImpl's LoadScalarIndex before this change). With the
// inventory keyed by (field, indexID) the second index trips nothing and no
// longer replaces its sibling: the two coexist as independent entries.
//
// The production path is LoadDiff -> LoadBatchIndexes -> committer.Commit ->
// LoadIndex(is_replace=false); both entries share LoadScalarIndex, and
// SegmentLoadInfoTest.GetLoadDiffWithTwoScalarIndexesOnSameField proves the two
// land in the same indexes_to_load[field] vector.
TEST_P(TestChunkSegment, MultiScalarIndexOnSameFieldLoads) {
    using namespace milvus::segcore;
    auto seg = dynamic_cast<ChunkedSegmentSealedImpl*>(segment.get());
    ASSERT_NE(seg, nullptr);
    auto fid = fields.at("int64");

    std::vector<int64_t> data(test_data_count * chunk_num);
    for (int i = 0; i < chunk_num; i++) {
        auto pw = seg->chunk_data<int64_t>(nullptr, fid, i);
        auto d = pw.get();
        std::copy(d.data(),
                  d.data() + test_data_count,
                  data.begin() + i * test_data_count);
    }

    // indexID -> the reader object itself; the assertions below pin down which
    // one was handed back.
    std::map<int64_t, const index::IIndexReaderBase*> raw_readers;
    auto load_inverted_index = [&](int64_t index_id) {
        auto opened = milvus::test::consumer::BuildScalarReader<int64_t>(
            fid,
            DataType::INT64,
            index::INVERTED_INDEX_TYPE,
            data.size(),
            data.data());
        raw_readers[index_id] = opened.reader.get();
        LoadMultiIndex(*seg, std::move(opened), DataType::INT64, fid, index_id);
    };

    // first index: loads normally, the field turns index_ready
    ASSERT_NO_THROW(load_inverted_index(1));
    ASSERT_TRUE(seg->HasIndex(fid));

    // second index (same field, different indexID): AssertInfo(!has_index) is gone
    ASSERT_NO_THROW(load_inverted_index(2));

    // Two entries in the inventory, reported ascending by index identity so the
    // container's hash order plays no part.
    const auto capability = seg->ResolveIndexCapability(nullptr, fid);
    ASSERT_EQ(capability.entries().size(), 2u);
    EXPECT_EQ(capability.entries()[0].key,
              (IndexKey{fid, IndexIdentity::PreBuiltIndex(1)}));
    EXPECT_EQ(capability.entries()[1].key,
              (IndexKey{fid, IndexIdentity::PreBuiltIndex(2)}));
    for (const auto& entry : capability.entries()) {
        EXPECT_EQ(entry.family, index::families::kInverted);
        EXPECT_TRUE(entry.json_path.empty());
        EXPECT_TRUE(entry.caps.predicate);
        EXPECT_FALSE(entry.caps.ngram_candidates);
    }
    EXPECT_TRUE(seg->HasIndex(fid));

    // Both indexes can still be pinned, and each pins its own reader.
    milvus::OpContext op_ctx;
    auto pinned_1 = seg->CreateIndexReader(
        &op_ctx, IndexKey{fid, IndexIdentity::PreBuiltIndex(1)});
    ASSERT_NE(pinned_1, nullptr);
    auto pinned_2 = seg->CreateIndexReader(
        &op_ctx, IndexKey{fid, IndexIdentity::PreBuiltIndex(2)});
    ASSERT_NE(pinned_2, nullptr);

    // Loading the same indexID again is a no-op, not a second entry: a reopen
    // that re-lists the index, or a retried load, must not disturb the field.
    ASSERT_NO_THROW(load_inverted_index(2));
    EXPECT_EQ(seg->ResolveIndexCapability(nullptr, fid).entries().size(), 2u);
}

// D9 + T8: two casts on one JSON path are two different identities (the identity
// is the indexID, not the path), so both load and each can be pinned on its own.
// One of them is the flat router (cast JSON) and the other a typed cast on the
// same path, which is exactly the pair that must never be confused.
//
// Also covers I1/I3: a non-NGRAM JSON path index must NOT set the field's
// index_ready_bitset -- HasIndex() feeds plan sampling and has to stay narrow.
TEST(MultiScalarIndexOnSameField, JsonSamePathTwoCastTypesBothLoadAndPin) {
    using namespace milvus::segcore;
    auto schema = std::make_shared<Schema>();
    auto pk_fid = schema->AddDebugField("pk", DataType::INT64);
    auto json_fid = schema->AddDebugField("json_field", DataType::JSON);
    schema->set_primary_field_id(pk_fid);

    auto segment = CreateSealedSegment(
        schema, nullptr, -1, SegcoreConfig::default_config(), false);
    auto seg = dynamic_cast<ChunkedSegmentSealedImpl*>(segment.get());
    ASSERT_NE(seg, nullptr);

    const std::vector<std::string> json_rows = {
        R"({"a": 1})", R"({"a": "2"})", R"({"a": 3})", R"({"a": "4"})"};
    auto json_field = milvus::test::expr_index::JsonField(json_rows);

    auto load_json_cast =
        [&](int64_t index_id,
            const std::string& cast) -> const index::IIndexReaderBase* {
        auto opened = milvus::test::expr_index::BuildIndex(
            json_fid,
            DataType::JSON,
            index::INVERTED_INDEX_TYPE,
            {json_field},
            {{JSON_PATH, "/a"}, {JSON_CAST_TYPE, cast}});
        auto* raw = opened.reader.get();
        LoadMultiIndex(*seg,
                       std::move(opened),
                       DataType::JSON,
                       json_fid,
                       index_id,
                       {{JSON_PATH, "/a"}, {JSON_CAST_TYPE, cast}});
        return raw;
    };

    auto* double_reader = load_json_cast(11, "DOUBLE");
    auto* varchar_reader = load_json_cast(12, "VARCHAR");

    const auto capability = seg->ResolveIndexCapability(nullptr, json_fid);
    ASSERT_EQ(capability.entries().size(), 2u)
        << "two casts on one path are two identities (different indexIDs)";
    EXPECT_EQ(capability.entries()[0].json_path, "/a");
    EXPECT_EQ(capability.entries()[0].json_cast_type.data_type(),
              JsonCastType::DataType::DOUBLE);
    EXPECT_EQ(capability.entries()[1].json_path, "/a");
    EXPECT_EQ(capability.entries()[1].json_cast_type.data_type(),
              JsonCastType::DataType::VARCHAR);

    // Both pin individually, and each pins its own reader (not the sibling cast).
    milvus::OpContext op_ctx;
    auto pinned_double = seg->CreateIndexReader(
        &op_ctx, IndexKey{json_fid, IndexIdentity::PreBuiltIndex(11)});
    ASSERT_NE(pinned_double, nullptr);
    auto pinned_varchar = seg->CreateIndexReader(
        &op_ctx, IndexKey{json_fid, IndexIdentity::PreBuiltIndex(12)});
    ASSERT_NE(pinned_varchar, nullptr);
    (void)double_reader;
    (void)varchar_reader;

    // I2: HasJsonIndex recognises "a non-NGRAM JSON path index".
    EXPECT_TRUE(seg->HasJsonIndex(json_fid));
    // I1/I3: a JSON path index (non-NGRAM) does not go into index_ready_bitset.
    EXPECT_FALSE(seg->HasIndex(json_fid));
}

// Regression: with an NGRAM index and a typed index on the same JSON path, an
// exact operator must select the typed one.
//
// A JSON NGRAM's cast type is VARCHAR, so a plain string comparison looks
// compatible and a term query over n-gram tokens would return wrong rows
// silently (a row containing "xabcx" matches == "abc", and a literal longer than
// the max gram never matches). Selection is metadata-only, so the rule is a
// capability bit: an NGRAM entry is a candidate family (caps.exact == false) and
// only pattern operators ask for it.
TEST(MultiScalarIndexOnSameField, JsonPinSkipsNgramAndPicksTyped) {
    using namespace milvus::segcore;
    auto schema = std::make_shared<Schema>();
    auto pk_fid = schema->AddDebugField("pk", DataType::INT64);
    auto json_fid = schema->AddDebugField("json_field", DataType::JSON);
    schema->set_primary_field_id(pk_fid);

    auto segment = CreateSealedSegment(
        schema, nullptr, -1, SegcoreConfig::default_config(), false);
    auto seg = dynamic_cast<ChunkedSegmentSealedImpl*>(segment.get());
    ASSERT_NE(seg, nullptr);

    const std::vector<std::string> json_rows = {R"({"a": "abc"})",
                                                R"({"a": "xabcx"})",
                                                R"({"a": "abd"})",
                                                R"({"a": "ab"})"};
    auto json_field = milvus::test::expr_index::JsonField(json_rows);

    auto load = [&](int64_t index_id,
                    const std::string& index_type,
                    std::map<std::string, std::string> extra_params)
        -> const index::IIndexReaderBase* {
        // The JSON identity params are fixed for this field; anything the caller adds
        // (NGRAM's min_gram/max_gram, for one) has to reach the builder or the reader
        // cannot be constructed at all.
        std::map<std::string, std::string> params = {
            {JSON_PATH, "/a"}, {JSON_CAST_TYPE, "VARCHAR"}};
        params.insert(extra_params.begin(), extra_params.end());
        auto opened = milvus::test::expr_index::BuildIndex(
            json_fid, DataType::JSON, index_type, {json_field}, params);
        auto* raw = opened.reader.get();
        LoadMultiIndex(*seg,
                       std::move(opened),
                       DataType::JSON,
                       json_fid,
                       index_id,
                       std::move(extra_params));
        return raw;
    };

    // NGRAM has the smaller indexID: without the capability rule it would win the
    // tie for an exact operator.
    auto* ngram_reader = load(21,
                              index::NGRAM_INDEX_TYPE,
                              {{JSON_PATH, "/a"},
                               {JSON_CAST_TYPE, "VARCHAR"},
                               {index::MIN_GRAM, "2"},
                               {index::MAX_GRAM, "4"}});
    auto* typed_reader = load(22,
                              index::INVERTED_INDEX_TYPE,
                              {{JSON_PATH, "/a"}, {JSON_CAST_TYPE, "VARCHAR"}});
    ASSERT_NE(ngram_reader, typed_reader);

    const auto capability = seg->ResolveIndexCapability(nullptr, json_fid);
    ASSERT_EQ(capability.entries().size(), 2u);
    EXPECT_TRUE(capability.entries()[0].caps.ngram_candidates);
    EXPECT_FALSE(capability.entries()[0].caps.exact);
    EXPECT_TRUE(capability.entries()[1].caps.predicate);

    // An exact operator on this path must resolve to the typed index.
    exec::ExprIndexRequirement eq_req{
        .field_id = json_fid,
        .reader = exec::RequiredReader::Predicate,
        .value_type = DataType::VARCHAR,
        .is_json_field = true,
        .json_path = "/a",
        .accepts_candidates = false,
    };
    auto eq_decision = exec::DetermineExecPath(eq_req, capability);
    ASSERT_FALSE(eq_decision.candidates.empty());
    EXPECT_EQ(eq_decision.candidates.front(),
              (IndexKey{json_fid, IndexIdentity::PreBuiltIndex(22)}));
    milvus::OpContext op_ctx;
    auto pinned_eq =
        seg->CreateIndexReader(&op_ctx, eq_decision.candidates.front());
    ASSERT_NE(pinned_eq, nullptr);

    // A pattern operator on the same path does take the NGRAM candidate.
    exec::ExprIndexRequirement prefix_req{
        .field_id = json_fid,
        .reader = exec::RequiredReader::PatternMatch,
        .value_type = DataType::VARCHAR,
        .is_json_field = true,
        .json_path = "/a",
        .accepts_candidates = true,
    };
    auto prefix_decision = exec::DetermineExecPath(prefix_req, capability);
    ASSERT_FALSE(prefix_decision.candidates.empty());
    EXPECT_EQ(prefix_decision.candidates.front(),
              (IndexKey{json_fid, IndexIdentity::PreBuiltIndex(21)}));
}

// Regression (the observable half of the conservative raw-data flag): the
// field-level flag has to report false while one field carries several indexes.
//
// The flag is per-field and written by whichever index was loaded last, while a
// reader selects and pins one entry -- the two can differ, and a true would let
// the reader reverse-look-up through an index that has no raw data and fail. With
// several indexes it reports false, so readers fall back to the raw column.
TEST(MultiScalarIndexOnSameField, RawDataFlagStaysFalseWithSeveralIndexes) {
    using namespace milvus::segcore;
    auto schema = std::make_shared<Schema>();
    auto pk_fid = schema->AddDebugField("pk", DataType::INT64);
    auto int_fid = schema->AddDebugField("int64_field", DataType::INT64);
    schema->set_primary_field_id(pk_fid);

    auto segment = CreateSealedSegment(
        schema, nullptr, -1, SegcoreConfig::default_config(), false);
    auto seg = dynamic_cast<ChunkedSegmentSealedImpl*>(segment.get());
    ASSERT_NE(seg, nullptr);

    const std::vector<int64_t> values = {1, 2, 3, 4};
    auto load = [&](int64_t index_id, bool has_raw_data) {
        auto opened = milvus::test::consumer::BuildScalarReader<int64_t>(
            int_fid,
            DataType::INT64,
            index::INVERTED_INDEX_TYPE,
            values.size(),
            values.data());
        auto info = MakeMultiIndexLoadInfo(
            std::move(opened), DataType::INT64, int_fid, index_id);
        LoadResourceRequest request{};
        request.has_raw_data = has_raw_data;
        info.load_resource_request = request;
        seg->LoadIndex(info);
    };

    // Single index: the flag reports what that index says.
    load(31, /*has_raw_data=*/true);
    EXPECT_TRUE(seg->IndexHasRawData(int_fid));

    // Second index on the same field turns field-level IndexHasRawData false
    // under the single-index raw-data rule, even when it also carries raw data.
    load(32, /*has_raw_data=*/true);
    EXPECT_FALSE(seg->IndexHasRawData(int_fid));

    // Adding a sibling without raw data turns field-level IndexHasRawData false.
    load(33, /*has_raw_data=*/false);
    EXPECT_TRUE(seg->HasIndex(int_fid));
    EXPECT_FALSE(seg->IndexHasRawData(int_fid))
        << "with an entry that lacks raw data the field must fall back to the "
           "column";
    // Both predicates have to answer the same thing: the load/skip path (the
    // column-group skip, FillDefaultValueFields) and the read path
    // (bulk_subscript's fallback) read the same semantics. IndexHasRawData is the
    // guarded predicate they all go through -- "HasIndexRawDataFromState("
    // appears only at its definition and inside that guard.
    //
    // HasRawData(field) is deliberately not compared here: with no published
    // index-ready bit it returns true by contract ("the column is the raw data"),
    // a different layer from this case's staged-only LoadIndex.

    // Both indexes are still there and both pin (the conservative flag hurt
    // neither).
    milvus::OpContext op_ctx;
    EXPECT_NE(seg->CreateIndexReader(
                  &op_ctx, IndexKey{int_fid, IndexIdentity::PreBuiltIndex(31)}),
              nullptr);
    EXPECT_NE(seg->CreateIndexReader(
                  &op_ctx, IndexKey{int_fid, IndexIdentity::PreBuiltIndex(32)}),
              nullptr);
}

// T4/T5/T6: which of a field's several indexes does a filter leaf take? The
// choice is metadata-only (exec::DetermineExecPath over index::ReaderCaps) and
// the pinned reader is not reachable from the expression, so a recording segment
// captures "which inventory entry did the selection layer pin" -- that is the
// layer's outward contract (IndexCapability(field) -> PinIndex(key)).
TEST(MultiScalarIndexOnSameField, SelectionPicksByCapabilityPerLeaf) {
    using namespace milvus::segcore;
    auto schema = std::make_shared<Schema>();
    auto varchar_fid = schema->AddDebugField("varchar", DataType::VARCHAR);

    const std::vector<std::string> rows = {
        "prefix_a", "prefix_b", "other", "prefix_c", "other_d"};
    auto field = milvus::test::expr_index::StringField(rows);

    milvus::test::expr_index::RawFieldFiles raw_files;
    auto segment =
        std::make_unique<RecordingScalarIndexSegment>(schema, /*segment_id=*/1);
    segment->LoadFieldData(raw_files.Prepare(varchar_fid, {field}));

    LoadMultiIndex(
        *segment,
        milvus::test::expr_index::BuildIndex(varchar_fid,
                                             DataType::VARCHAR,
                                             index::INVERTED_INDEX_TYPE,
                                             {field}),
        DataType::VARCHAR,
        varchar_fid,
        kInvertedIndexId);
    LoadMultiIndex(*segment,
                   milvus::test::expr_index::BuildIndex(
                       varchar_fid,
                       DataType::VARCHAR,
                       index::NGRAM_INDEX_TYPE,
                       {field},
                       {{index::MIN_GRAM, 2}, {index::MAX_GRAM, 4}}),
                   DataType::VARCHAR,
                   varchar_fid,
                   kNgramIndexId);

    // The leaf really has a choice: both entries are reported, ascending by
    // index identity.
    const auto capability =
        segment->ResolveIndexCapability(nullptr, varchar_fid);
    ASSERT_EQ(capability.entries().size(), 2u);
    EXPECT_EQ(capability.entries()[0].key,
              (IndexKey{varchar_fid,
                        IndexIdentity::PreBuiltIndex(kInvertedIndexId)}));
    EXPECT_TRUE(capability.entries()[0].caps.predicate);
    EXPECT_EQ(
        capability.entries()[1].key,
        (IndexKey{varchar_fid, IndexIdentity::PreBuiltIndex(kNgramIndexId)}));
    EXPECT_TRUE(capability.entries()[1].caps.ngram_candidates);

    // T4: equality is not a pattern operator, so the NGRAM candidate is not even
    // a candidate; INVERTED is pinned and there is no fallback to raw data.
    proto::plan::GenericValue equal_value;
    equal_value.set_string_val("prefix_a");
    auto equal_expr = std::make_shared<expr::UnaryRangeFilterExpr>(
        expr::ColumnInfo(varchar_fid, DataType::VARCHAR),
        proto::plan::OpType::Equal,
        equal_value,
        std::vector<proto::plan::GenericValue>());
    segment->pinned_keys_.clear();
    EXPECT_TRUE(milvus::test::CanExprExecuteAllAtOnce(
        equal_expr, segment.get(), rows.size()))
        << "Equal must go through an index, not the raw column";
    ASSERT_EQ(segment->pinned_keys_.size(), 1u)
        << "only the index actually used is pinned";
    EXPECT_EQ(
        segment->pinned_keys_.front(),
        (IndexKey{varchar_fid, IndexIdentity::PreBuiltIndex(kInvertedIndexId)}))
        << "Equal must not pin the NGRAM sibling on the same field";

    auto equal_plan =
        std::make_shared<plan::FilterBitsNode>(DEFAULT_PLANNODE_ID, equal_expr);
    auto equal_result = query::ExecuteQueryExpr(
        equal_plan, segment.get(), rows.size(), MAX_TIMESTAMP);
    EXPECT_EQ(equal_result.count(), 1);
    EXPECT_TRUE(equal_result[0]);

    // T5: LIKE '%prefix%' becomes InnerMatch plus the literal "prefix", which
    // INVERTED cannot serve and an NGRAM candidate answers -- so the NGRAM
    // entry is pinned and the INVERTED sibling is not.
    proto::plan::GenericValue prefix_value;
    prefix_value.set_string_val("prefix");
    auto like_expr = std::make_shared<expr::UnaryRangeFilterExpr>(
        expr::ColumnInfo(varchar_fid, DataType::VARCHAR),
        proto::plan::OpType::InnerMatch,
        prefix_value,
        std::vector<proto::plan::GenericValue>());
    segment->pinned_keys_.clear();
    EXPECT_TRUE(milvus::test::CanExprExecuteAllAtOnce(
        like_expr, segment.get(), rows.size()));
    ASSERT_EQ(segment->pinned_keys_.size(), 1u);
    EXPECT_EQ(
        segment->pinned_keys_.front(),
        (IndexKey{varchar_fid, IndexIdentity::PreBuiltIndex(kNgramIndexId)}))
        << "LIKE must take the NGRAM candidate, not the INVERTED sibling";

    auto like_plan =
        std::make_shared<plan::FilterBitsNode>(DEFAULT_PLANNODE_ID, like_expr);
    auto like_result = query::ExecuteQueryExpr(
        like_plan, segment.get(), rows.size(), MAX_TIMESTAMP);
    // The NGRAM candidate is a SUPERSET, so every row it returns has to be
    // rechecked; the answer must still be exactly the raw-column answer.
    EXPECT_EQ(like_result.count(), 3);
    EXPECT_TRUE(like_result[0]);
    EXPECT_TRUE(like_result[1]);
    EXPECT_FALSE(like_result[2]);
    EXPECT_TRUE(like_result[3]);
    EXPECT_FALSE(like_result[4]);
}

// T6: a field with only an NGRAM index and an equality leaf. An NGRAM index
// serves pattern leaves only, so the leaf must fall back to the raw column rather
// than borrow it.
TEST(MultiScalarIndexOnSameField, EqualNeverUsesAnNgramOnlyField) {
    using namespace milvus::segcore;
    auto schema = std::make_shared<Schema>();
    auto varchar_fid = schema->AddDebugField("varchar", DataType::VARCHAR);

    const std::vector<std::string> rows = {"prefix_a", "other"};
    auto field = milvus::test::expr_index::StringField(rows);

    milvus::test::expr_index::RawFieldFiles raw_files;
    auto segment =
        std::make_unique<RecordingScalarIndexSegment>(schema, /*segment_id=*/2);
    segment->LoadFieldData(raw_files.Prepare(varchar_fid, {field}));
    LoadMultiIndex(*segment,
                   milvus::test::expr_index::BuildIndex(
                       varchar_fid,
                       DataType::VARCHAR,
                       index::NGRAM_INDEX_TYPE,
                       {field},
                       {{index::MIN_GRAM, 2}, {index::MAX_GRAM, 4}}),
                   DataType::VARCHAR,
                   varchar_fid,
                   kNgramIndexId);

    const auto capability =
        segment->ResolveIndexCapability(nullptr, varchar_fid);
    ASSERT_EQ(capability.entries().size(), 1u);
    EXPECT_TRUE(capability.entries()[0].caps.ngram_candidates);
    // A whole-field NGRAM index still folds into the field's readiness bit (a
    // JSON NGRAM one does too; only JSON path indexes without NGRAM stay out), so
    // the leaf does consider the index path before metadata rules it out.
    EXPECT_TRUE(segment->HasIndex(varchar_fid));

    // The segment-side half of the rule: metadata alone says no entry can serve
    // an equality predicate.
    exec::ExprIndexRequirement eq_req{
        .field_id = varchar_fid,
        .reader = exec::RequiredReader::Predicate,
        .value_type = DataType::VARCHAR,
        .is_json_field = false,
        .accepts_candidates = false,
    };
    EXPECT_TRUE(exec::DetermineExecPath(eq_req, capability).candidates.empty());

    proto::plan::GenericValue equal_value;
    equal_value.set_string_val("prefix_a");
    auto equal_expr = std::make_shared<expr::UnaryRangeFilterExpr>(
        expr::ColumnInfo(varchar_fid, DataType::VARCHAR),
        proto::plan::OpType::Equal,
        equal_value,
        std::vector<proto::plan::GenericValue>());
    segment->pinned_keys_.clear();
    EXPECT_FALSE(milvus::test::CanExprExecuteAllAtOnce(
        equal_expr, segment.get(), rows.size()))
        << "NGRAM cannot serve Equal => fall back to RawData";
    EXPECT_TRUE(segment->pinned_keys_.empty())
        << "Equal must not even try to pin the NGRAM index";

    auto equal_plan =
        std::make_shared<plan::FilterBitsNode>(DEFAULT_PLANNODE_ID, equal_expr);
    auto equal_result = query::ExecuteQueryExpr(
        equal_plan, segment.get(), rows.size(), MAX_TIMESTAMP);
    EXPECT_EQ(equal_result.count(), 1);
    EXPECT_TRUE(equal_result[0]);
}

TEST(MultiScalarIndexOnSameField,
     SingleIndexRawDataRuleAndAvoidColdLazyResolve) {
    using namespace milvus::segcore;
    auto schema = std::make_shared<Schema>();
    auto pk_fid = schema->AddDebugField("pk", DataType::INT64);
    auto varchar_fid =
        schema->AddDebugField("varchar_field", DataType::VARCHAR);
    schema->set_primary_field_id(pk_fid);

    auto segment = CreateSealedSegment(
        schema, nullptr, -1, SegcoreConfig::default_config(), false);
    auto seg = dynamic_cast<ChunkedSegmentSealedImpl*>(segment.get());
    ASSERT_NE(seg, nullptr);

    const std::vector<std::string> values = {"alpha", "beta", "gamma", "delta"};
    auto field = milvus::test::expr_index::StringField(values);

    auto load_type = [&](int64_t index_id,
                         const std::string& index_type,
                         bool has_raw_data) {
        auto opened = milvus::test::expr_index::BuildIndex(
            varchar_fid, DataType::VARCHAR, index_type, {field});
        auto info = MakeMultiIndexLoadInfo(
            std::move(opened), DataType::VARCHAR, varchar_fid, index_id);
        LoadResourceRequest req{};
        req.has_raw_data = has_raw_data;
        info.load_resource_request = req;
        seg->LoadIndex(info);
    };

    // Single index with raw data on field -> IndexHasRawData is true.
    load_type(41, index::ASCENDING_SORT, true);
    EXPECT_TRUE(seg->IndexHasRawData(varchar_fid));
    EXPECT_TRUE(seg->HasRawData(varchar_fid.get()));

    // Once a second index joins the same field (even with raw data), the rule
    // requires IndexHasRawData == false so multi-index fields always use raw column.
    load_type(42, index::MARISA_TRIE, true);
    EXPECT_FALSE(seg->IndexHasRawData(varchar_fid));

    // Verify lazy registration carries NGRAM kind and static capability
    // without invoking the lazy factory during IndexHasRawData checks.
    LoadIndexInfo lazy_ngram{};
    lazy_ngram.field_id = varchar_fid.get();
    lazy_ngram.field_type = DataType::VARCHAR;
    lazy_ngram.index_id = 43;
    lazy_ngram.index_params = {
        {index::INDEX_TYPE, index::NGRAM_INDEX_TYPE},
        {index::MIN_GRAM, "2"},
        {index::MAX_GRAM, "5"},
    };
    const auto reg = MakeSealedIndexRegistration(lazy_ngram);
    EXPECT_EQ(reg.registration.kind, IndexKind::Ngram);
    EXPECT_EQ(reg.registration.family, index::families::kNgram);
    EXPECT_EQ(reg.registration.params.ngram.min_gram, 2u);
    EXPECT_EQ(reg.registration.params.ngram.max_gram, 5u);
    ASSERT_TRUE(reg.static_capability.has_value());
    EXPECT_EQ(reg.static_capability->family, index::families::kNgram);

    // Omitted min_gram / max_gram keep legacy 0 sentinel; explicit empty/zero/
    // negative/non-numeric values fail fast with DataFormatBroken.
    {
        auto legacy_ngram = lazy_ngram;
        legacy_ngram.index_params.erase(index::MIN_GRAM);
        legacy_ngram.index_params.erase(index::MAX_GRAM);
        const auto parsed =
            MakeSealedIndexRegistration(legacy_ngram).registration.params.ngram;
        EXPECT_EQ(parsed.min_gram, 0u);
        EXPECT_EQ(parsed.max_gram, 0u);
    }
    for (const char* key : {index::MIN_GRAM, index::MAX_GRAM}) {
        for (const char* bad_val : {"", "0", "-1", "abc"}) {
            auto bad_ngram = lazy_ngram;
            bad_ngram.index_params[key] = bad_val;
            try {
                (void)MakeSealedIndexRegistration(bad_ngram);
                FAIL() << "expected DataFormatBroken for " << key << "="
                       << bad_val;
            } catch (const SegcoreError& e) {
                EXPECT_EQ(e.get_error_code(), ErrorCode::DataFormatBroken)
                    << key << "=" << bad_val;
            }
        }
    }

    // Verify lazy FMINDEX registration parses sa_sample_rate / block_bytes
    // with defaults (8, 64) and rejects non-positive / non-numeric values.
    {
        LoadIndexInfo lazy_fm{};
        lazy_fm.field_id = varchar_fid.get();
        lazy_fm.field_type = DataType::VARCHAR;
        lazy_fm.index_id = 44;
        lazy_fm.index_params = {
            {index::INDEX_TYPE, index::FMINDEX_INDEX_TYPE},
        };
        const auto default_fm = MakeSealedIndexRegistration(lazy_fm);
        EXPECT_EQ(default_fm.registration.family, index::families::kFmIndex);
        EXPECT_EQ(default_fm.registration.params.fmindex.sa_sample_rate, 8);
        EXPECT_EQ(default_fm.registration.params.fmindex.block_bytes, 64);

        lazy_fm.index_params[index::FM_SA_SAMPLE_RATE] = "4";
        lazy_fm.index_params[index::FM_BLOCK_BYTES] = "32";
        const auto custom_fm = MakeSealedIndexRegistration(lazy_fm);
        EXPECT_EQ(custom_fm.registration.params.fmindex.sa_sample_rate, 4);
        EXPECT_EQ(custom_fm.registration.params.fmindex.block_bytes, 32);

        for (const char* key :
             {index::FM_SA_SAMPLE_RATE, index::FM_BLOCK_BYTES}) {
            for (const char* bad_val : {"", "0", "-4", "xyz"}) {
                auto bad_fm = lazy_fm;
                bad_fm.index_params[key] = bad_val;
                try {
                    (void)MakeSealedIndexRegistration(bad_fm);
                    FAIL() << "expected DataFormatBroken for " << key << "="
                           << bad_val;
                } catch (const SegcoreError& e) {
                    EXPECT_EQ(e.get_error_code(), ErrorCode::DataFormatBroken)
                        << key << "=" << bad_val;
                }
            }
        }
    }

    std::atomic<int> factory_calls{0};
    lazy_ngram.lazy_index_factory =
        [&](milvus::OpContext*) -> IndexInventory::ResolvedData {
        ++factory_calls;
        ThrowInfo(ErrorCode::UnexpectedError, "cold lazy factory must not run");
    };
    seg->LoadIndex(lazy_ngram);
    EXPECT_FALSE(seg->IndexHasRawData(varchar_fid));
    EXPECT_EQ(factory_calls.load(), 0);

    // Eager HYBRID resolved to sort must NOT claim has_raw_data=true, matching
    // SegmentLoadInfo::BuildCache across reopens.
    auto int_fid = schema->AddDebugField("int_field", DataType::INT64);
    const std::vector<int64_t> int_rows = {10, 20, 30, 40, 50, 60, 70, 80};
    auto int_field =
        std::make_shared<FieldData<int64_t>>(DataType::INT64, false);
    int_field->FillFieldData(int_rows.data(), int_rows.size());

    auto seg3_ptr = CreateSealedSegment(
        schema, nullptr, -1, SegcoreConfig::default_config(), false);
    auto* seg3 = dynamic_cast<ChunkedSegmentSealedImpl*>(seg3_ptr.get());
    ASSERT_NE(seg3, nullptr);
    auto solo_hybrid = milvus::test::expr_index::BuildIndex(
        int_fid,
        DataType::INT64,
        index::HYBRID_INDEX_TYPE,
        {int_field},
        {{index::BITMAP_INDEX_CARDINALITY_LIMIT, 2}});
    auto solo_hybrid_info = MakeMultiIndexLoadInfo(
        std::move(solo_hybrid), DataType::INT64, int_fid, 53);
    solo_hybrid_info.load_resource_request.reset();
    seg3->LoadIndex(solo_hybrid_info);
    EXPECT_FALSE(seg3->IndexHasRawData(int_fid));
}

TEST(MultiScalarIndexOnSameField,
     LazyTypedJsonRegistrationAvoidsPrematureCompletenessDerivation) {
    using namespace milvus::segcore;
    for (const auto& [index_type, cast_type] :
         std::vector<std::pair<std::string, std::string>>{
             {index::INVERTED_INDEX_TYPE, "VARCHAR"},
             {index::ASCENDING_SORT, "DOUBLE"},
             {index::BITMAP_INDEX_TYPE, "VARCHAR"},
             {index::NGRAM_INDEX_TYPE, "VARCHAR"},
         }) {
        LoadIndexInfo lazy_json{};
        lazy_json.field_id = 101;
        lazy_json.field_type = DataType::JSON;
        lazy_json.index_id = 61;
        lazy_json.index_engine_version = 5;
        lazy_json.index_params = {
            {index::INDEX_TYPE, index_type},
            {JSON_PATH, "/k"},
            {JSON_CAST_TYPE, cast_type},
        };
        if (index_type == index::NGRAM_INDEX_TYPE) {
            lazy_json.index_params[index::MIN_GRAM] = "2";
            lazy_json.index_params[index::MAX_GRAM] = "4";
        }
        const auto reg = MakeSealedIndexRegistration(lazy_json);
        EXPECT_FALSE(reg.static_capability.has_value())
            << "typed JSON index " << index_type
            << " must defer completeness-dependent caps to Resolve";
    }
}

TEST(MultiScalarIndexOnSameField,
     SortedPrimaryKeyLoadsUserScalarIndexesAndKeepsRawColumn) {
    using namespace milvus::segcore;
    auto schema = std::make_shared<Schema>();
    auto pk_fid = schema->AddDebugField("pk", DataType::VARCHAR);
    schema->set_primary_field_id(pk_fid);

    auto segment = CreateSealedSegment(
        schema, nullptr, -1, SegcoreConfig::default_config(), true);
    auto* seg = dynamic_cast<ChunkedSegmentSealedImpl*>(segment.get());
    ASSERT_NE(seg, nullptr);

    const std::vector<std::string> pks = {
        "pk_alpha", "pk_beta", "pk_gamma", "pk_delta"};
    auto pk_field = milvus::test::expr_index::StringField(pks);

    auto cm = storage::RemoteChunkManagerSingleton::GetInstance()
                  .GetRemoteChunkManager();
    auto raw_load_info = PrepareSingleFieldInsertBinlog(
        kCollectionID, kPartitionID, kSegmentID, pk_fid.get(), {pk_field}, cm);
    seg->LoadFieldData(raw_load_info);

    auto opened_trie = milvus::test::expr_index::BuildIndex(
        pk_fid, DataType::VARCHAR, index::MARISA_TRIE, {pk_field});
    auto trie_info = MakeMultiIndexLoadInfo(
        std::move(opened_trie), DataType::VARCHAR, pk_fid, 71);
    LoadResourceRequest trie_req{};
    trie_req.has_raw_data = true;
    trie_info.load_resource_request = trie_req;
    seg->LoadIndex(trie_info);
    EXPECT_FALSE(seg->IndexHasRawData(pk_fid))
        << "PK must never mark index_has_raw_data even with a single "
           "raw-capable scalar index";
    EXPECT_TRUE(seg->HasRawData(pk_fid.get()))
        << "PK raw column is loaded so HasRawData must remain true";

    auto opened_ngram = milvus::test::expr_index::BuildIndex(
        pk_fid,
        DataType::VARCHAR,
        index::NGRAM_INDEX_TYPE,
        {pk_field},
        {{index::MIN_GRAM, 2}, {index::MAX_GRAM, 4}});
    LoadMultiIndex(
        *seg, std::move(opened_ngram), DataType::VARCHAR, pk_fid, 72);

    const auto caps = seg->ResolveIndexCapability(nullptr, pk_fid);
    EXPECT_EQ(caps.entries().size(), 2u);
    EXPECT_FALSE(seg->IndexHasRawData(pk_fid))
        << "PK must never mark index_has_raw_data so raw PK column stays "
           "loaded";
    EXPECT_TRUE(seg->HasRawData(pk_fid.get()))
        << "PK raw column remains loaded across multiple user scalar indexes";
}

TEST(test_chunk_segment, VectorArraySkippedRawColumnRetrieveAndStructOffsets) {
    using namespace milvus;
    using namespace milvus::segcore;
    constexpr int64_t kDim = 2;
    constexpr int64_t kRows = 4;

    auto schema = std::make_shared<Schema>();
    const auto pk = schema->AddDebugField("pk", DataType::INT64);
    schema->set_primary_field_id(pk);
    const auto label =
        schema->AddDebugArrayField("frames[label]", DataType::INT64, true);
    const auto struct_vec =
        schema->AddDebugVectorArrayField("frames[emb]",
                                         DataType::VECTOR_FLOAT,
                                         kDim,
                                         knowhere::metric::MAX_SIM,
                                         true);
    const auto legacy_struct_vec =
        schema->AddDebugVectorArrayField("frames[emb_legacy]",
                                         DataType::VECTOR_FLOAT,
                                         kDim,
                                         knowhere::metric::MAX_SIM,
                                         true);

    // Row layout (nullable):
    //   row 0: valid, 2 elements
    //   row 1: null
    //   row 2: valid, 0 elements (empty list)
    //   row 3: valid, 1 element
    const std::array<bool, kRows> row_valid{true, false, true, true};
    const std::array<size_t, 4> emb_offsets{0, 2, 2, 3};
    const std::array<size_t, 5> legacy_emb_offsets{0, 2, 2, 2, 3};
    const std::vector<float> flat_vecs{1.0F, 2.0F, 3.0F, 4.0F, 5.0F, 6.0F};

    // Load pk and scalar sibling frames[label] raw columns; omit raw columns
    // for frames[emb] and frames[emb_legacy].
    auto cm = storage::RemoteChunkManagerSingleton::GetInstance()
                  .GetRemoteChunkManager();
    auto pk_fd = storage::CreateFieldData(DataType::INT64, DataType::NONE);
    std::array<int64_t, kRows> pks{10, 20, 30, 40};
    pk_fd->FillFieldData(pks.data(), kRows);

    auto label_fd =
        storage::CreateFieldData(DataType::ARRAY, DataType::INT64, true);
    std::vector<Array> label_rows;
    {
        ScalarFieldProto r0;
        r0.mutable_long_data()->add_data(100);
        r0.mutable_long_data()->add_data(101);
        label_rows.emplace_back(r0);
        ScalarFieldProto r1_null;
        label_rows.emplace_back(r1_null);
        ScalarFieldProto r2;
        label_rows.emplace_back(r2);
        ScalarFieldProto r3;
        r3.mutable_long_data()->add_data(300);
        label_rows.emplace_back(r3);
    }
    uint8_t valid_bits = 0;
    for (int64_t i = 0; i < kRows; ++i) {
        if (row_valid[i]) {
            valid_bits |= uint8_t{1} << i;
        }
    }
    label_fd->FillFieldData(label_rows.data(), &valid_bits, kRows, 0);

    auto segment = CreateSealedSegment(schema);
    auto* sealed = dynamic_cast<ChunkedSegmentSealedImpl*>(segment.get());
    ASSERT_NE(sealed, nullptr);

    segment->LoadFieldData(PrepareSingleFieldInsertBinlog(
        kCollectionID, kPartitionID, kSegmentID, pk.get(), {pk_fd}, cm));
    segment->LoadFieldData(PrepareSingleFieldInsertBinlog(
        kCollectionID, kPartitionID, kSegmentID, label.get(), {label_fd}, cm));

    auto load_vec_array_index = [&](FieldId fid, bool with_validity) {
        auto opened = milvus::test::consumer::BuildVectorArrayReader<float>(
            DataType::VECTOR_FLOAT,
            knowhere::IndexEnum::INDEX_HNSW,
            knowhere::metric::MAX_SIM,
            kDim,
            kRows,
            3,
            flat_vecs.data(),
            with_validity ? std::span<const size_t>(emb_offsets)
                          : std::span<const size_t>(legacy_emb_offsets),
            Config{{knowhere::indexparam::M, 8},
                   {knowhere::indexparam::EFCONSTRUCTION, 32}},
            with_validity ? ValidityView::FromPacked(&valid_bits)
                          : ValidityView{});
        const auto* vec_reader =
            dynamic_cast<const index::IVectorReader*>(opened.reader.get());
        ASSERT_NE(vec_reader, nullptr);
        ASSERT_EQ(vec_reader->HasValidData(), with_validity);
        auto info =
            milvus::test::consumer::MakeLoadIndexInfo(std::move(opened),
                                                      DataType::VECTOR_ARRAY,
                                                      fid.get(),
                                                      DataType::VECTOR_FLOAT);
        info.load_resource_request.reset();
        segment->LoadIndex(info);
    };

    load_vec_array_index(struct_vec, true);
    load_vec_array_index(legacy_struct_vec, false);

    // Raw columns were never loaded, yet both fields report raw data available
    // via their embedding-list vector indexes.
    EXPECT_FALSE(segment->HasFieldData(struct_vec));
    EXPECT_TRUE(segment->HasRawData(struct_vec.get()));
    EXPECT_FALSE(segment->HasFieldData(legacy_struct_vec));
    EXPECT_TRUE(segment->HasRawData(legacy_struct_vec.get()));

    // Struct element offsets remain bound to both skipped-raw VECTOR_ARRAYs.
    auto label_offsets = segment->GetStructElementOffsets(label);
    ASSERT_NE(label_offsets, nullptr);
    EXPECT_EQ(segment->GetStructElementOffsets(struct_vec), label_offsets);
    EXPECT_EQ(segment->GetStructElementOffsets(legacy_struct_vec),
              label_offsets);
    EXPECT_EQ(label_offsets->ElementIDRangeOfRow(0),
              (std::pair<int32_t, int32_t>{0, 2}));
    EXPECT_EQ(label_offsets->ElementIDRangeOfRow(1),
              (std::pair<int32_t, int32_t>{2, 2}));
    EXPECT_EQ(label_offsets->ElementIDRangeOfRow(2),
              (std::pair<int32_t, int32_t>{2, 2}));
    EXPECT_EQ(label_offsets->ElementIDRangeOfRow(3),
              (std::pair<int32_t, int32_t>{2, 3}));

    // ApplyFieldValidDataByRange, ApplyFieldValidDataByOffsets, and
    // bulk_subscript work for both index-backed valid_data (HasValidData=true)
    // and legacy indexes falling back to StructElementOffsetsSealed
    // (HasValidData=false).
    milvus::OpContext op_ctx;
    for (auto fid : {struct_vec, legacy_struct_vec}) {
        TargetBitmap range_valid(kRows, true);
        segment->ApplyFieldValidDataByRange(
            &op_ctx, fid, 0, kRows, TargetBitmapView(range_valid));
        for (int64_t i = 0; i < kRows; ++i) {
            EXPECT_EQ(range_valid[i], row_valid[i]);
        }

        const std::array<int64_t, 3> query_offsets{3, 1, 0};
        TargetBitmap offset_valid(query_offsets.size(), true);
        segment->ApplyFieldValidDataByOffsets(&op_ctx,
                                              fid,
                                              query_offsets.data(),
                                              query_offsets.size(),
                                              TargetBitmapView(offset_valid));
        EXPECT_TRUE(offset_valid[0]);
        EXPECT_FALSE(offset_valid[1]);
        EXPECT_TRUE(offset_valid[2]);

        // bulk_subscript serves exact vectors, empty list, and null validity
        // straight from the index.
        const std::array<int64_t, kRows> all_ids{0, 1, 2, 3};
        auto out = segment->bulk_subscript(&op_ctx, fid, all_ids.data(), kRows);
        ASSERT_NE(out, nullptr);
        const auto& out_valid = GetFieldDataRowValidData(*out);
        ASSERT_EQ(out_valid.size(), kRows);
        for (int64_t i = 0; i < kRows; ++i) {
            EXPECT_EQ(out_valid.Get(i), row_valid[i]);
        }
        const auto& arr = out->vectors().vector_array();
        ASSERT_EQ(arr.data_size(), kRows);
        EXPECT_EQ(arr.data(0).float_vector().data_size(), 4);
        EXPECT_FLOAT_EQ(arr.data(0).float_vector().data(0), 1.0F);
        EXPECT_FLOAT_EQ(arr.data(0).float_vector().data(3), 4.0F);
        EXPECT_EQ(arr.data(1).float_vector().data_size(), 0);
        EXPECT_EQ(arr.data(2).float_vector().data_size(), 0);
        EXPECT_EQ(arr.data(3).float_vector().data_size(), 2);
        EXPECT_FLOAT_EQ(arr.data(3).float_vector().data(0), 5.0F);
        EXPECT_FLOAT_EQ(arr.data(3).float_vector().data(1), 6.0F);

        // Strict all-null subset exercises the valid_count == 0 early return.
        const std::array<int64_t, 1> null_only_ids{1};
        auto null_out = segment->bulk_subscript(
            &op_ctx, fid, null_only_ids.data(), null_only_ids.size());
        ASSERT_NE(null_out, nullptr);
        const auto& null_valid = GetFieldDataRowValidData(*null_out);
        ASSERT_EQ(null_valid.size(), 1);
        EXPECT_FALSE(null_valid.Get(0));
        ASSERT_EQ(null_out->vectors().vector_array().data_size(), 1);
        EXPECT_EQ(null_out->vectors()
                      .vector_array()
                      .data(0)
                      .float_vector()
                      .data_size(),
                  0);
    }

    // DropFieldData on an indexed struct-child VECTOR_ARRAY preserves its
    // struct_element_offsets_map binding.
    segment->DropFieldData(struct_vec);
    EXPECT_EQ(segment->GetStructElementOffsets(struct_vec), label_offsets);
    segment->DropFieldData(legacy_struct_vec);
    EXPECT_EQ(segment->GetStructElementOffsets(legacy_struct_vec),
              label_offsets);
}
