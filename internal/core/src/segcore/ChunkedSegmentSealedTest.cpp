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
#include <stdlib.h>
#include <string.h>
#include <time.h>
#include <algorithm>
#include <array>
#include <chrono>
#include <cstdint>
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
#include <unordered_map>
#include <unordered_set>
#include <utility>
#include <vector>

#include "NamedType/named_type_impl.hpp"
#include "NamedType/underlying_functionalities.hpp"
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
#include "common/Utils.h"
#include "common/protobuf_utils.h"
#include "exec/QueryContext.h"
#include "expr/ITypeExpr.h"
#include "index/ScalarIndex.h"
#include "knowhere/version.h"
#include "segcore/Utils.h"
#include "filemanager/InputStream.h"
#include "gtest/gtest.h"
#include "index/Index.h"
#include "index/IndexFactory.h"
#include "index/IndexInfo.h"
#include "index/Meta.h"
#include "knowhere/comp/index_param.h"
#include "knowhere/config.h"
#include "mmap/ChunkedColumn.h"
#include "pb/plan.pb.h"
#include "pb/schema.pb.h"
#include "plan/PlanNode.h"
#include "query/ExecPlanNodeVisitor.h"
#include "query/PlanImpl.h"
#include "query/SearchOnSealed.h"
#include "segcore/ChunkedSegmentSealedImpl.h"
#include "segcore/OutputFields.h"
#include "segcore/SegcoreConfig.h"
#include "segcore/SegmentSealed.h"
#include "segcore/Types.h"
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
    int bulk_is_valid_calls = 0;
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
        ++probe_->bulk_is_valid_calls;
        ChunkedVectorArrayColumn::BulkIsValid(
            op_ctx, std::move(fn), offsets, count);
    }

 private:
    std::shared_ptr<OffsetsPreparationProbe> probe_;
};

std::shared_ptr<ChunkedColumnInterface>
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

TEST(test_chunk_segment, OutputFieldsInheritSequenceWithSeparateUsage) {
    folly::CancellationSource source;
    OpContext parent(source.getToken());
    parent.runtime_load_priority = LoadSchedulingPriority::Urgent;
    auto fields = segcore::FetchOutputFields(
        {FieldId(101), FieldId(102)},
        42,
        &parent,
        [&](FieldId, OpContext* ctx) {
            EXPECT_EQ(ctx->sequence_id, parent.sequence_id);
            EXPECT_EQ(ctx->cancellation_token, parent.cancellation_token);
            EXPECT_EQ(ctx->runtime_load_priority, parent.runtime_load_priority);
            ctx->storage_usage.scanned_total_bytes += 8;
            return std::make_unique<DataArray>();
        });
    ASSERT_EQ(fields.size(), 2);
    EXPECT_EQ(fields[0].scanned_total_bytes, 8);
    EXPECT_EQ(fields[1].scanned_total_bytes, 8);
    EXPECT_EQ(parent.storage_usage.scanned_total_bytes.load(), 0);
}

TEST(test_chunk_segment, PrimaryKeyReadInheritsSequenceWithSeparateUsage) {
    class ProbeSegment final : public segcore::ChunkedSegmentSealedImpl {
     public:
        using ChunkedSegmentSealedImpl::bulk_subscript;
        using ChunkedSegmentSealedImpl::ChunkedSegmentSealedImpl;

        std::unique_ptr<DataArray>
        bulk_subscript(OpContext* ctx,
                       FieldId,
                       const int64_t*,
                       int64_t count) const override {
            EXPECT_EQ(count, 1);
            observed_sequence = ctx->sequence_id;
            ctx->storage_usage.scanned_total_bytes += 8;
            auto data = std::make_unique<DataArray>();
            data->set_type(proto::schema::DataType::Int64);
            data->mutable_scalars()->mutable_long_data()->add_data(42);
            return data;
        }

        mutable uint64_t observed_sequence = 0;
    };
    auto schema = std::make_shared<Schema>();
    schema->set_primary_field_id(schema->AddDebugField("pk", DataType::INT64));
    ProbeSegment segment(
        schema, nullptr, segcore::SegcoreConfig::default_config(), 42);
    query::Plan plan(schema);
    auto result = MakeSearchResult({0});
    OpContext parent;
    parent.storage_usage.scanned_total_bytes = 100;
    segment.FillPrimaryKeys(&plan, result, &parent);
    EXPECT_EQ(segment.observed_sequence, parent.sequence_id);
    EXPECT_EQ(parent.storage_usage.scanned_total_bytes.load(), 100);
    EXPECT_EQ(result.search_storage_cost_.scanned_total_bytes, 8);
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
segcore::LoadIndexInfo
MakeProjectScalarIndex(FieldId field,
                       DataType type,
                       int64_t count,
                       const T* values,
                       const bool* validity = nullptr,
                       const std::string& index_type = "STL_SORT") {
    storage::FileManagerContext context;
    context.fieldDataMeta.field_id = field.get();
    context.indexMeta.field_id = field.get();
    context.indexMeta.build_id = rand();
    context.fieldDataMeta.field_schema.set_fieldid(field.get());
    context.fieldDataMeta.field_schema.set_data_type(
        static_cast<proto::schema::DataType>(type));
    context.fieldDataMeta.field_schema.set_nullable(validity != nullptr);
    index::CreateIndexInfo create{};
    create.field_type = type;
    create.index_type = index_type;
    auto index =
        index::IndexFactory::GetInstance().CreateScalarIndex(create, context);
    auto* scalar = dynamic_cast<index::ScalarIndex<T>*>(index.get());
    AssertInfo(scalar != nullptr, "test scalar index type mismatch");
    if (index_type == index::INVERTED_INDEX_TYPE) {
        scalar->BuildWithRawDataForUT(count, values);
    } else {
        scalar->Build(count, values, validity);
    }
    segcore::LoadIndexInfo info{};
    info.field_id = field.get();
    info.field_type = type;
    info.num_rows = count;
    info.index_engine_version =
        knowhere::Version::GetCurrentVersion().VersionNumber();
    info.index_params = GenIndexParams(index.get());
    info.cache_index = CreateTestCacheIndex("project_" + std::to_string(rand()),
                                            std::move(index));
    return info;
}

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
    auto info = MakeProjectScalarIndex(field,
                                       type,
                                       values.size(),
                                       values.data(),
                                       nullable ? valid.data() : nullptr);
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
            auto info = MakeProjectScalarIndex(
                field, DataType::INT64, rows, values, validity.data());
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
                    dataset.raw_);
    ASSERT_EQ(segment->CaptureReadSnapshot(), nullptr);
    auto values = dataset.get_col<int8_t>(field);
    auto valid = dataset.get_col_valid(field);
    const int64_t offsets[] = {3, 1, 3, 0};
    TargetBitmap validity(4);
    auto result = segcore::bulk_script_field_data(nullptr,
                                                  field,
                                                  DataType::INT8,
                                                  offsets,
                                                  4,
                                                  segment.get(),
                                                  validity,
                                                  nullptr);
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
    auto info = MakeProjectScalarIndex(field, DataType::INT64, 5, index_values);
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

namespace {

class CancelledProjectIndexTranslator final : public TestIndexTranslator {
 public:
    using TestIndexTranslator::TestIndexTranslator;
    std::vector<std::pair<cachinglayer::cid_t, index::IndexBasePtr>>
    get_cells(OpContext*, const std::vector<cachinglayer::cid_t>&) override {
        throw SegcoreError(ErrorCode::FollyCancel,
                           "injected reader cancellation");
    }
};

}  // namespace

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
        auto info = MakeProjectScalarIndex(
            field,
            DataType::INT64,
            5,
            values,
            nullptr,
            scenario == "predicate_only" ? "INVERTED" : "STL_SORT");
        info.load_resource_request = LoadResourceRequest{};
        // Deliberately contradict the predicate-only index's real capability.
        info.load_resource_request->has_raw_data = true;
        segment->LoadIndex(info);
        ASSERT_TRUE(sealed->IndexHasRawData(field));
        ASSERT_TRUE(segment->HasFieldData(field));
        auto runtime = sealed->TestCloneMutableRuntimeResourceState();
        if (scenario == "missing_index") {
            runtime->scalar_indexings.erase(field);
        } else if (scenario == "initialization_error") {
            runtime->scalar_indexings[field] =
                cachinglayer::Manager::GetInstance()
                    .CreateCacheSlot<index::IndexBase>(
                        std::make_unique<CancelledProjectIndexTranslator>(
                            "project_cancel", index::IndexBasePtr{}));
        }
        sealed->TestPublishRuntimeResourceState(runtime);
        auto state = sealed->TestGetPublishedStateSnapshot();
        if (scenario == "missing_runtime") {
            // Publishing a null runtime is a no-op; build the inconsistent
            // pinned state explicitly without changing the live segment.
            Sealed::StateDelta delta;
            delta.runtime =
                std::shared_ptr<const Sealed::RuntimeResourceState>{};
            state = sealed->TestBuildNextPublishedState(state, delta);
            ASSERT_EQ(state->runtime, nullptr);
        }
        ASSERT_TRUE(state->index_has_raw_data.at(field));
        TargetBitmap validity(3);
        int64_t output[3] = {};
        for (bool protobuf : {false, true}) {
            SCOPED_TRACE(protobuf);
            try {
                if (protobuf) {
                    sealed->bulk_subscript_from_state(
                        state, nullptr, field, offsets, 3);
                } else {
                    sealed->bulk_subscript_from_state(state,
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
        auto fallback_info =
            MakeProjectScalarIndex(field, DataType::INT64, 5, values);
        fallback_info.load_resource_request = LoadResourceRequest{};
        sealed->TestLoadIndex(fallback_info, true, nullptr);
        ASSERT_FALSE(sealed->IndexHasRawData(field));
        segment->bulk_subscript(nullptr,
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
        auto retrieved = segment->bulk_subscript(nullptr, field, offsets, 3);
        EXPECT_EQ(retrieved->SerializeAsString(),
                  expected->SerializeAsString());
    }
}

TEST(test_chunk_segment, ScalarDirectReverseLookupWritesOutput) {
    const std::array<std::string, 5> values{
        "", "short", std::string(256, 'x'), "other", "last"};
    const int64_t offsets[] = {3, 1, 3, 0, 2, 4};
    for (const auto& type : {index::ASCENDING_SORT, index::MARISA_TRIE}) {
        SCOPED_TRACE(type);
        for (int mode : {0, 1, 2}) {
            SCOPED_TRACE(mode);
            std::array<bool, 5> valid{true, false, true, true, false};
            if (mode == 2) {
                valid.fill(false);
            }
            auto info =
                MakeProjectScalarIndex(FieldId(101),
                                       DataType::VARCHAR,
                                       values.size(),
                                       values.data(),
                                       mode == 0 ? nullptr : valid.data(),
                                       type);
            auto pin = cachinglayer::SemiInlineGet(
                info.cache_index->PinCells(nullptr, {0}));
            auto* scalar = dynamic_cast<const index::ScalarIndex<std::string>*>(
                pin->get_cell_of(0));
            ASSERT_NE(scalar, nullptr);
            ASSERT_TRUE(scalar->HasRawData());
            for (auto offset : offsets) {
                bool expected_valid = mode == 0 || valid[offset];
                std::string output = "unchanged";
                EXPECT_EQ(scalar->Reverse_Lookup(offset, output),
                          expected_valid);
                EXPECT_EQ(output,
                          expected_valid ? values[offset] : "unchanged");
                auto legacy = scalar->Reverse_Lookup(offset);
                EXPECT_EQ(legacy.has_value(), expected_valid);
                if (legacy.has_value()) {
                    EXPECT_EQ(*legacy, values[offset]);
                }
            }
        }
    }
}

TEST(test_chunk_segment, ScalarDirectReverseLookupUnsupportedIndexes) {
    const std::array<std::string, 2> values{"first", "second"};
    for (const auto& type :
         {index::BITMAP_INDEX_TYPE, index::HYBRID_INDEX_TYPE}) {
        SCOPED_TRACE(type);
        auto info = MakeProjectScalarIndex(FieldId(101),
                                           DataType::VARCHAR,
                                           values.size(),
                                           values.data(),
                                           nullptr,
                                           type);
        auto pin = cachinglayer::SemiInlineGet(
            info.cache_index->PinCells(nullptr, {0}));
        auto* scalar = dynamic_cast<const index::ScalarIndex<std::string>*>(
            pin->get_cell_of(0));
        ASSERT_NE(scalar, nullptr);

        std::string output = "unchanged";
        try {
            scalar->Reverse_Lookup(0, output);
            FAIL() << "expected direct reverse lookup to be unsupported";
        } catch (const SegcoreError& error) {
            EXPECT_EQ(error.get_error_code(), ErrorCode::Unsupported);
        }
        EXPECT_EQ(output, "unchanged");

        auto legacy = scalar->Reverse_Lookup(0);
        ASSERT_TRUE(legacy.has_value());
        EXPECT_EQ(*legacy, values[0]);
    }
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

TEST(test_chunk_segment, SealedReopenRebuildsAfterTextStatsAreRemoved) {
    auto schema = std::make_shared<Schema>();
    const auto pk = schema->AddDebugField("pk", DataType::INT64);
    schema->set_primary_field_id(pk);
    std::map<std::string, std::string> params{{WARMUP_KEY, "disable"}};
    const auto text = schema->AddDebugVarcharField(FieldName("text"),
                                                   DataType::VARCHAR,
                                                   65536,
                                                   /*nullable=*/false,
                                                   /*enable_match=*/true,
                                                   /*enable_analyzer=*/true,
                                                   params,
                                                   std::nullopt);
    schema = Schema::ParseFrom(schema->ToProto());
    auto data = segcore::DataGen(schema, 2);
    auto segment = CreateSealedWithFieldDataLoaded(schema, data);
    auto& sealed = static_cast<segcore::ChunkedSegmentSealedImpl&>(*segment);
    proto::segcore::SegmentLoadInfo load_info;
    load_info.set_segmentid(sealed.get_segment_id());
    load_info.set_num_of_rows(2);
    sealed.SetLoadInfo(load_info);
    sealed.CreateTextIndex(text);
    ASSERT_TRUE(sealed.TestGetLoadInfoSnapshot()->HasTextIndexCreated(text));

    auto persisted = load_info;
    auto& stats = (*persisted.mutable_textstatslogs())[text.get()];
    stats.set_fieldid(text.get());
    stats.set_buildid(5001);
    // Cache warmup is disabled, so no index file is read during Reopen.
    stats.add_files("unused-lazy-text-index");
    sealed.Reopen(nullptr, persisted);
    ASSERT_FALSE(sealed.TestGetLoadInfoSnapshot()->HasTextIndexCreated(text));

    sealed.Reopen(nullptr, load_info);
    EXPECT_TRUE(sealed.TestGetLoadInfoSnapshot()->HasTextIndexCreated(text));
    const auto reader = sealed.GetTextIndex(nullptr, text);
    ASSERT_NE(reader.get(), nullptr);
    EXPECT_EQ(reader.get()->IsNotNull().count(), 2);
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
        initial.schema = schema;
        initial.load_info = current->load_info;
        initial.runtime = sealed->TestFreezeRuntimeResourceState(runtime);
        initial.commit_ts = current->commit_ts;
        auto staged = sealed->TestBuildNextPublishedState(current, initial);
        segcore::ChunkedSegmentSealedImpl::StateDelta final;
        final.schema = schema;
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

    EXPECT_EQ(probe->bulk_is_valid_calls, 0);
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
            *schema, info, "items");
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
            *schema, info, "items");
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
    auto file_manager_ctx = storage::FileManagerContext();
    file_manager_ctx.fieldDataMeta.field_schema.set_data_type(
        milvus::proto::schema::Int64);
    file_manager_ctx.fieldDataMeta.field_schema.set_fieldid(fid.get());
    file_manager_ctx.fieldDataMeta.field_id = fid.get();
    milvus::storage::IndexMeta index_meta;
    index_meta.field_id = fid.get();
    index_meta.build_id = rand();
    index_meta.index_version = rand();
    file_manager_ctx.indexMeta = index_meta;
    index::CreateIndexInfo create_index_info;
    create_index_info.field_type = DataType::INT64;
    create_index_info.index_type = index::INVERTED_INDEX_TYPE;
    auto index = index::IndexFactory::GetInstance().CreateScalarIndex(
        create_index_info, file_manager_ctx);
    std::vector<int64_t> data(test_data_count * chunk_num);
    for (int i = 0; i < chunk_num; i++) {
        auto pw = segment->chunk_data<int64_t>(nullptr, fid, i);
        auto d = pw.get();
        std::copy(d.data(),
                  d.data() + test_data_count,
                  data.begin() + i * test_data_count);
    }

    index->BuildWithRawDataForUT(data.size(), data.data());
    segcore::LoadIndexInfo load_index_info;
    load_index_info.index_params = GenIndexParams(index.get());
    load_index_info.cache_index =
        CreateTestCacheIndex("test", std::move(index));
    load_index_info.field_id = fid.get();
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
    auto file_manager_ctx = storage::FileManagerContext();
    file_manager_ctx.fieldDataMeta.field_schema.set_data_type(
        milvus::proto::schema::Int64);
    file_manager_ctx.fieldDataMeta.field_schema.set_fieldid(fid.get());
    file_manager_ctx.fieldDataMeta.field_id = fid.get();
    milvus::storage::IndexMeta index_meta;
    index_meta.field_id = fid.get();
    index_meta.build_id = rand();
    index_meta.index_version = rand();
    file_manager_ctx.indexMeta = index_meta;
    index::CreateIndexInfo create_index_info;
    create_index_info.field_type = DataType::INT64;
    create_index_info.index_type = index::INVERTED_INDEX_TYPE;
    auto index = index::IndexFactory::GetInstance().CreateScalarIndex(
        create_index_info, file_manager_ctx);
    std::vector<int64_t> data(test_data_count * chunk_num);
    for (int i = 0; i < chunk_num; i++) {
        auto pw = segment->chunk_data<int64_t>(nullptr, fid, i);
        auto d = pw.get();
        std::copy(d.data(),
                  d.data() + test_data_count,
                  data.begin() + i * test_data_count);
    }
    index->BuildWithRawDataForUT(data.size(), data.data());
    segcore::LoadIndexInfo load_index_info;
    load_index_info.index_params = GenIndexParams(index.get());
    load_index_info.cache_index =
        CreateTestCacheIndex("test", std::move(index));
    load_index_info.field_id = fid.get();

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
    bool pk_is_string = GetParam();
    auto segment_impl = dynamic_cast<ChunkedSegmentSealedImpl*>(segment.get());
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
    BitsetType bitset =
        query::ExecuteQueryExpr(plan, segment.get(), active_count, query_ts);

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
    BitsetType bitset =
        query::ExecuteQueryExpr(plan, segment.get(), active_count, query_ts);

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
