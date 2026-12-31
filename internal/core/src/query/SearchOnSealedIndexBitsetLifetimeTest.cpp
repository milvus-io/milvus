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

#include <folly/CancellationToken.h>
#include <folly/ScopeGuard.h>

#include <algorithm>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <cstring>
#include <future>
#include <map>
#include <memory>
#include <mutex>
#include <numeric>
#include <optional>
#include <string>
#include <unordered_map>
#include <vector>

#include "common/BitsetView.h"
#include "common/Chunk.h"
#include "common/Utils.h"
#include "common/IndexMeta.h"
#include "common/QueryInfo.h"
#include "common/QueryResult.h"
#include "common/Schema.h"
#include "common/Types.h"
#include "common/GroupByTypes.h"
#include "index/contracts/query/IVectorReader.h"
#include "knowhere/comp/index_param.h"
#include "knowhere/dataset.h"
#include "mmap/ChunkedColumn.h"
#include "mmap/ChunkedColumnGroup.h"
#include "query/SearchOnGrowing.h"
#include "query/SearchOnSealed.h"
#include "query/Utils.h"
#include "exec/operator/search-groupby/SearchGroupByOperator.h"
#include "segcore/SegmentGrowing.h"
#include "segcore/SegmentGrowingImpl.h"
#include "segcore/SegmentSealed.h"
#include "segcore/test_utils/ConsumerIndexTestUtils.h"
#include "segcore/Utils.h"
#include "test_utils/DataGen.h"
#include "test_utils/SegcoreConfigUtils.h"
#include "test_utils/cachinglayer_test_utils.h"
#include "test_utils/storage_test_utils.h"

namespace milvus::query {
namespace {

constexpr int64_t kDim = 36;
constexpr int64_t kTopK = 15;

std::vector<uint8_t>
MakeLogicalBitsetBytes(int64_t total_count) {
    std::vector<uint8_t> logical_bitset_bytes((total_count + 7) / 8, 0);
    for (int64_t i = 0; i < total_count; i += 7) {
        logical_bitset_bytes[i >> 3] |= 1U << (i & 0x07);
    }
    return logical_bitset_bytes;
}

TargetBitmap
MakeAdditionalFilter(int64_t total_count) {
    TargetBitmap additional_filter(total_count, false);
    for (int64_t i = 3; i < total_count; i += 5) {
        additional_filter[i] = true;
    }
    return additional_filter;
}

bool
IsFiltered(const std::vector<uint8_t>& bitset_bytes, int64_t offset) {
    return (bitset_bytes[offset >> 3] & (1U << (offset & 0x07))) != 0;
}

template <typename IsValid>
void
AssertSearchUsesCombinedLogicalFilter(SearchResult& search_result,
                                      const std::vector<uint8_t>& base_filter,
                                      const TargetBitmap& additional_filter,
                                      IsValid&& is_valid) {
    // Exercise ordinary Search through each real provider (sealed index,
    // nullable raw chunks, growing). Quotas differ from the phase-one topK.
    ASSERT_TRUE(search_result.CanSearchFilteredVectors());
    auto shared_filter =
        std::make_shared<TargetBitmap>(additional_filter.clone());
    for (int64_t remaining : {1, 2, 4}) {
        auto searched =
            search_result.SearchFilteredVectors(shared_filter, remaining);
        ASSERT_TRUE(searched);
        const auto& batch = **searched;
        EXPECT_FALSE(batch.vector_iterators_.has_value());
        EXPECT_FALSE(batch.CanSearchFilteredVectors());
        EXPECT_EQ(batch.total_nq_, 1);
        EXPECT_EQ(batch.unity_topK_, remaining);
        ASSERT_EQ(batch.seg_offsets_.size(), remaining);
        ASSERT_EQ(batch.distances_.size(), remaining);
        std::unordered_set<int64_t> seen;
        for (auto offset : batch.seg_offsets_) {
            ASSERT_GE(offset, 0);
            ASSERT_LT(offset, additional_filter.size());
            EXPECT_TRUE(seen.insert(offset).second);
            EXPECT_FALSE(IsFiltered(base_filter, offset));
            EXPECT_FALSE(additional_filter[offset]);
            EXPECT_TRUE(is_valid(offset));
        }
    }
    for (size_t i = 0; i < shared_filter->size(); ++i) {
        (*shared_filter)[i] = true;
    }
    auto empty = search_result.SearchFilteredVectors(shared_filter, 2);
    ASSERT_TRUE(empty);
    EXPECT_FALSE((**empty).vector_iterators_.has_value());
    EXPECT_EQ((**empty).seg_offsets_,
              (std::vector<int64_t>{INVALID_SEG_OFFSET, INVALID_SEG_OFFSET}));
}

std::unique_ptr<bool[]>
MakeValidData(int64_t total_count, int64_t& valid_count) {
    std::unique_ptr<bool[]> valid_data(new bool[total_count]);
    valid_count = 0;
    for (int64_t i = 0; i < total_count; ++i) {
        valid_data[i] = i % 10 != 9;
        if (valid_data[i]) {
            ++valid_count;
        }
    }
    return valid_data;
}

std::vector<float>
MakeCompactVectors(int64_t valid_count, int64_t dim) {
    std::vector<float> vectors(static_cast<size_t>(valid_count * dim));
    for (size_t i = 0; i < vectors.size(); ++i) {
        vectors[i] = static_cast<float>((i % 97) + 1) / 97.0F;
    }
    return vectors;
}

SearchInfo
MakeGroupBySearchInfo(FieldId vector_field,
                      FieldId group_by_field,
                      const MetricType& metric_type) {
    SearchInfo search_info;
    search_info.field_id_ = vector_field;
    search_info.topk_ = kTopK;
    search_info.round_decimal_ = -1;
    search_info.metric_type_ = metric_type;
    search_info.search_params_ = knowhere::Json{
        {knowhere::indexparam::NPROBE, "32"},
    };
    search_info.group_by_field_ids_.push_back(group_by_field);
    search_info.group_size_ = 3;
    search_info.strict_group_size_ = true;
    return search_info;
}

void
AssertVectorIteratorUsableAfterSearchReturns(SearchResult& search_result,
                                             int64_t max_results,
                                             size_t expected_pinned_bitsets) {
    ASSERT_EQ(search_result.pinned_bitsets_.size(), expected_pinned_bitsets);
    ASSERT_TRUE(search_result.vector_iterators_.has_value());
    ASSERT_FALSE(search_result.vector_iterators_->empty());

    auto iterator = search_result.vector_iterators_->at(0);
    ASSERT_NE(iterator, nullptr);

    int64_t result_count = 0;
    while (iterator->HasNext() && result_count < max_results) {
        auto result = iterator->Next();
        ASSERT_TRUE(result.has_value());
        ++result_count;
    }
    ASSERT_GT(result_count, 0);
}

const DataArray&
FindFieldData(const segcore::GeneratedData& dataset, FieldId field_id) {
    for (const auto& field_data : dataset.raw_->fields_data()) {
        if (field_data.field_id() == field_id.get()) {
            return field_data;
        }
    }
    ThrowInfo(FieldIDInvalid, "field id not found: {}", field_id.get());
}

int64_t
CountValidRows(const DataArray& data, int64_t total_count) {
    const auto& valid_data = GetFieldDataRowValidData(data);
    if (valid_data.empty()) {
        return total_count;
    }
    return std::count(valid_data.begin(), valid_data.end(), true);
}

std::shared_ptr<ChunkedColumn>
BuildNullableFloatVectorColumn(const FieldMeta& field_meta,
                               int64_t total_count,
                               int64_t dim,
                               const bool* valid_data,
                               const std::vector<float>& vectors,
                               std::vector<std::vector<char>>& chunk_buffers,
                               std::vector<int64_t> rows_per_chunk = {}) {
    std::vector<std::unique_ptr<Chunk>> chunks;
    if (rows_per_chunk.empty()) {
        rows_per_chunk.push_back(total_count);
    }

    int64_t logical_begin = 0;
    int64_t physical_begin = 0;
    for (auto chunk_rows : rows_per_chunk) {
        int64_t chunk_valid_count = 0;
        for (int64_t i = 0; i < chunk_rows; ++i) {
            if (valid_data[logical_begin + i]) {
                ++chunk_valid_count;
            }
        }

        auto null_bitmap_bytes = (chunk_rows + 7) / 8;
        auto vector_data_bytes =
            static_cast<size_t>(chunk_valid_count * dim) * sizeof(float);
        auto buffer_size = null_bitmap_bytes + vector_data_bytes;
        chunk_buffers.emplace_back(buffer_size, 0);
        char* buffer = chunk_buffers.back().data();

        int64_t chunk_physical = 0;
        for (int64_t i = 0; i < chunk_rows; ++i) {
            if (!valid_data[logical_begin + i]) {
                continue;
            }
            buffer[i >> 3] |= 1U << (i & 0x07);
            const auto* src =
                vectors.data() +
                static_cast<size_t>((physical_begin + chunk_physical) * dim);
            auto* dst =
                buffer + null_bitmap_bytes +
                static_cast<size_t>(chunk_physical * dim) * sizeof(float);
            std::memcpy(dst, src, static_cast<size_t>(dim) * sizeof(float));
            ++chunk_physical;
        }

        auto chunk_mmap_guard =
            std::make_shared<ChunkMmapGuard>(nullptr, 0, "");
        chunks.emplace_back(
            std::make_unique<FixedWidthChunk>(chunk_rows,
                                              dim,
                                              buffer,
                                              buffer_size,
                                              sizeof(float),
                                              true,
                                              chunk_mmap_guard));
        logical_begin += chunk_rows;
        physical_begin += chunk_valid_count;
    }
    AssertInfo(logical_begin == total_count,
               "nullable test chunk rows do not match total rows");
    AssertInfo(physical_begin * dim == static_cast<int64_t>(vectors.size()),
               "nullable test compact vectors do not match valid rows");

    auto translator = std::make_unique<TestChunkTranslator>(
        rows_per_chunk, "", std::move(chunks));
    auto slot =
        cachinglayer::Manager::GetInstance().CreateCacheSlot<milvus::Chunk>(
            std::move(translator), nullptr);
    auto column = std::make_shared<ChunkedColumn>(std::move(slot), field_meta);
    column->BuildValidRowIds(nullptr);
    return column;
}

test::consumer::OpenedIndex
BuildNullableVectorIndex(
    int64_t total_count,
    int64_t dim,
    const bool* valid_data,
    const std::vector<float>& vectors,
    const std::string& index_type = knowhere::IndexEnum::INDEX_FAISS_IVFFLAT) {
    return test::consumer::BuildVectorReader<float>(
        DataType::VECTOR_FLOAT,
        index_type,
        knowhere::metric::COSINE,
        dim,
        total_count,
        vectors.data(),
        index_type == "HNSW" ? Config{{"M", 16}, {"efConstruction", 100}}
                             : Config{{knowhere::indexparam::NLIST, "128"}},
        true,
        ValidityView::FromExpanded(valid_data),
        vectors.size() / dim);
}

void
AssertNullableReaderMapping(const index::IVectorReader& reader,
                            int64_t total_count,
                            int64_t valid_count,
                            const bool* valid_data) {
    ASSERT_TRUE(reader.HasValidData());
    ASSERT_EQ(reader.ValidCount(), valid_count);
    for (int64_t row = 0; row < total_count; ++row) {
        ASSERT_EQ(reader.IsRowValid(row), valid_data[row])
            << "logical row " << row;
    }
    EXPECT_FALSE(reader.IsRowValid(total_count));
}

segcore::LoadIndexInfo
MakeNullableIndexLoadInfo(test::consumer::OpenedIndex opened,
                          FieldId field_id,
                          int64_t logical_rows,
                          milvus::OpContext** observed_ctx = nullptr) {
    segcore::LoadIndexInfo info{};
    info.field_id = field_id.get();
    info.field_type = DataType::VECTOR_FLOAT;
    info.index_id = test::expr_index::NextFixtureId();
    info.index_engine_version =
        knowhere::Version::GetCurrentVersion().VersionNumber();
    info.index_family = opened.family;
    info.index_value_type = opened.reader->ValueType();
    info.index_caps = opened.caps;
    info.num_rows = logical_rows;
    const auto* reader =
        dynamic_cast<const index::IVectorReader*>(opened.reader.get());
    info.dim = reader->Dim();
    for (const auto& [key, value] : opened.params.items()) {
        info.index_params.emplace(
            key, value.is_string() ? value.get<std::string>() : value.dump());
    }
    info.load_resource_request = LoadResourceRequest{};
    info.index = observed_ctx != nullptr
                     ? std::make_shared<ContextObservingIndex>(
                           std::move(opened.index), observed_ctx)
                     : std::move(opened.index);
    return info;
}

segcore::SegmentSealedUPtr
BuildIndexSearchSegment(const SchemaPtr& schema,
                        FieldId vector_field,
                        int64_t logical_rows,
                        segcore::LoadIndexInfo& info) {
    auto data = segcore::DataGen(schema, logical_rows);
    auto segment = CreateSealedWithFieldDataLoaded(
        schema, data, false, {vector_field.get()});
    segment->LoadIndex(info);
    return segment;
}

struct NullableRawVectorFixture {
    SchemaPtr schema;
    FieldId vector_field;
    FieldId pk_field;
    int64_t total_count = 0;
    int64_t valid_count = 0;
    int64_t filtered_logical = 0;
    int64_t target_logical = 0;
    std::unique_ptr<bool[]> valid_data;
    std::vector<float> compact_vectors;
    std::vector<float> query;
};

NullableRawVectorFixture
MakeNullableRawVectorFixture(int64_t total_count = 1400,
                             int64_t filtered_logical = 1100,
                             int64_t target_logical = 1200) {
    NullableRawVectorFixture fixture;
    fixture.schema = std::make_shared<Schema>();
    fixture.vector_field = fixture.schema->AddDebugField(
        "vector", DataType::VECTOR_FLOAT, kDim, knowhere::metric::L2, true);
    fixture.pk_field = fixture.schema->AddDebugField("pk", DataType::INT64);
    fixture.schema->set_primary_field_id(fixture.pk_field);
    fixture.total_count = total_count;
    fixture.filtered_logical = filtered_logical;
    fixture.target_logical = target_logical;
    fixture.valid_data = std::make_unique<bool[]>(total_count);
    fixture.query.assign(kDim, 0.0F);

    for (int64_t logical = 0; logical < total_count; ++logical) {
        const bool valid =
            (logical == filtered_logical || logical == target_logical)
                ? true
                : logical % 17 != 5;
        fixture.valid_data[logical] = valid;
        if (!valid) {
            continue;
        }
        ++fixture.valid_count;
        for (int64_t dim = 0; dim < kDim; ++dim) {
            float value = 1000.0F + static_cast<float>(logical + dim);
            if (logical == filtered_logical || logical == target_logical) {
                value = 0.0F;
            }
            fixture.compact_vectors.push_back(value);
        }
    }
    return fixture;
}

std::unique_ptr<InsertRecordProto>
MakeNullableRawVectorInsertData(const NullableRawVectorFixture& fixture) {
    std::vector<int64_t> pks(fixture.total_count);
    std::iota(pks.begin(), pks.end(), 0);

    auto insert_data = std::make_unique<InsertRecordProto>();
    auto pk_array =
        segcore::CreateDataArrayFrom(pks.data(),
                                     nullptr,
                                     fixture.total_count,
                                     (*fixture.schema)[fixture.pk_field]);
    auto vector_array = segcore::CreateVectorDataArrayFrom(
        fixture.compact_vectors.data(),
        fixture.valid_data.get(),
        fixture.total_count,
        fixture.valid_count,
        (*fixture.schema)[fixture.vector_field]);
    insert_data->mutable_fields_data()->AddAllocated(pk_array.release());
    insert_data->mutable_fields_data()->AddAllocated(vector_array.release());
    insert_data->set_num_rows(fixture.total_count);
    return insert_data;
}

std::unique_ptr<segcore::SegmentGrowing>
MakeGrowingNullableRawVectorSegment(const NullableRawVectorFixture& fixture) {
    auto& config = segcore::SegcoreConfig::default_config();
    segcore::ScopedSegcoreConfigRestore config_restore(config);
    config.set_chunk_rows(2048);
    config.set_enable_interim_segment_index(false);

    auto segment = segcore::CreateGrowingSegment(
        fixture.schema, empty_index_meta, 0, config);
    auto insert_data = MakeNullableRawVectorInsertData(fixture);
    std::vector<idx_t> row_ids(fixture.total_count);
    std::vector<Timestamp> timestamps(fixture.total_count, 100);
    std::iota(row_ids.begin(), row_ids.end(), 0);
    auto offset = segment->PreInsert(fixture.total_count);
    segment->Insert(offset,
                    fixture.total_count,
                    row_ids.data(),
                    timestamps.data(),
                    std::make_shared<InsertRecordProto>(*insert_data));
    return segment;
}

SearchInfo
MakeNullableRawVectorSearchInfo(FieldId vector_field,
                                int64_t topk,
                                std::optional<float> radius = std::nullopt,
                                bool iterator_v2 = false) {
    SearchInfo search_info;
    search_info.field_id_ = vector_field;
    search_info.topk_ = topk;
    search_info.round_decimal_ = -1;
    search_info.metric_type_ = knowhere::metric::L2;
    search_info.search_params_ = knowhere::Json{
        {knowhere::indexparam::NPROBE, "1"},
    };
    if (radius.has_value()) {
        search_info.search_params_[knowhere::meta::RADIUS] = radius.value();
    }
    if (iterator_v2) {
        SearchIteratorV2Info iterator_info;
        iterator_info.batch_size = topk;
        search_info.iterator_v2_info_ = iterator_info;
    }
    return search_info;
}

BitsetView
MakeSingleFilteredBitset(TargetBitmap& bitmap, int64_t filtered_logical) {
    bitmap.set(filtered_logical);
    return BitsetView(bitmap);
}

void
ExpectTargetReturnedAndFilteredSkipped(const SearchResult& result,
                                       int64_t target_logical,
                                       int64_t filtered_logical) {
    ASSERT_FALSE(result.seg_offsets_.empty());
    EXPECT_EQ(result.seg_offsets_[0], target_logical);
    EXPECT_EQ(std::find(result.seg_offsets_.begin(),
                        result.seg_offsets_.end(),
                        filtered_logical),
              result.seg_offsets_.end())
        << "filtered logical id must not be returned";
}

SearchResult
SearchGrowingNullableRawBruteForce(const NullableRawVectorFixture& fixture,
                                   SearchInfo search_info) {
    auto segment = MakeGrowingNullableRawVectorSegment(fixture);
    auto* growing_segment =
        dynamic_cast<segcore::SegmentGrowingImpl*>(segment.get());
    AssertInfo(growing_segment != nullptr, "failed to create growing segment");

    search_info.active_count_ = fixture.total_count;
    TargetBitmap filter(fixture.total_count, false);
    auto bitset = MakeSingleFilteredBitset(filter, fixture.filtered_logical);

    SearchResult result;
    SearchOnGrowing(*growing_segment,
                    search_info,
                    fixture.query.data(),
                    nullptr,
                    1,
                    MAX_TIMESTAMP,
                    bitset,
                    nullptr,
                    result);
    return result;
}

SearchResult
SearchSealedNullableRawBruteForce(const NullableRawVectorFixture& fixture,
                                  const SearchInfo& search_info,
                                  std::vector<int64_t> rows_per_chunk = {}) {
    std::vector<std::vector<char>> chunk_buffers;
    auto column =
        BuildNullableFloatVectorColumn((*fixture.schema)[fixture.vector_field],
                                       fixture.total_count,
                                       kDim,
                                       fixture.valid_data.get(),
                                       fixture.compact_vectors,
                                       chunk_buffers,
                                       std::move(rows_per_chunk));
    AssertInfo(column->GetOffsetMapping().IsEnabled(),
               "sealed nullable column must build an offset mapping");

    TargetBitmap filter(fixture.total_count, false);
    auto bitset = MakeSingleFilteredBitset(filter, fixture.filtered_logical);

    SearchResult result;
    SearchOnSealedColumn(*fixture.schema,
                         column.get(),
                         search_info,
                         std::map<std::string, std::string>{},
                         fixture.query.data(),
                         nullptr,
                         1,
                         fixture.total_count,
                         bitset,
                         nullptr,
                         result);
    return result;
}

}  // namespace

TEST(StrictGroupHnswSearch, PreservesParametersForIndependentPhaseTwo) {
    constexpr int64_t n = 1000;
    auto schema = std::make_shared<Schema>();
    auto vector_field = schema->AddDebugField(
        "vector", DataType::VECTOR_FLOAT, kDim, knowhere::metric::COSINE);
    auto group_field = schema->AddDebugField("group", DataType::INT64);
    auto pk = schema->AddDebugField("pk", DataType::INT64);
    schema->set_primary_field_id(pk);
    auto data = segcore::DataGen(schema, n);
    for (auto& column : *data.raw_->mutable_fields_data()) {
        if (column.field_id() == group_field.get()) {
            for (int64_t i = 0; i < n; ++i) {
                column.mutable_scalars()->mutable_long_data()->set_data(i,
                                                                        i % 2);
            }
        }
    }
    auto segment = CreateSealedWithFieldDataLoaded(schema, data);
    auto vectors = MakeCompactVectors(n, kDim);
    auto valid = std::make_unique<bool[]>(n);
    std::fill_n(valid.get(), n, true);
    auto index =
        BuildNullableVectorIndex(n, kDim, valid.get(), vectors, "HNSW");
    const auto& entry =
        dynamic_cast<const index::IVectorReader&>(*index.reader);
    for (const auto& [ef, as_string] : std::vector<std::pair<int, bool>>{
             {0, false}, {32, false}, {64, false}, {32, true}, {64, true}}) {
        SCOPED_TRACE(ef);
        auto info = MakeGroupBySearchInfo(
            vector_field, group_field, knowhere::metric::COSINE);
        info.topk_ = 2;
        info.group_size_ = 5;
        info.search_params_ = knowhere::Json::object();
        if (ef != 0)
            info.search_params_["ef"] = as_string
                                            ? knowhere::Json(std::to_string(ef))
                                            : knowhere::Json(ef);
        const auto original_params = info.search_params_;
        SearchResult result;
        SearchOnSealedIndex(
            *schema, entry, info, vectors.data(), nullptr, 1, {}, result);
        // VectorSearchNode normally supplies the segment row count.
        result.total_data_cnt_ = n;
        ASSERT_TRUE(result.CanSearchFilteredVectors());
        auto filter = std::make_shared<TargetBitmap>(n, false);
        // Inherited explicit parameters are valid for both quotas. When ef is
        // absent, leave default selection to the backend.
        for (int64_t remaining : {4, 32}) {
            auto completed = result.SearchFilteredVectors(filter, remaining);
            ASSERT_TRUE(completed);
            ASSERT_EQ((**completed).seg_offsets_.size(), remaining);
            for (auto id : (**completed).seg_offsets_) EXPECT_GE(id, 0);
            const auto phase2 = StrictGroupSearchInfo(info, remaining);
            auto expected_params = original_params;
            expected_params[knowhere::meta::TOPK] = remaining;
            expected_params["skip_refine"] = false;
            EXPECT_EQ(phase2.search_params_, expected_params);
        }
        std::vector<CompositeGroupKey> groups;
        std::vector<int64_t> offsets;
        std::vector<float> distances;
        std::vector<size_t> prefix;
        exec::SearchGroupBy(nullptr,
                            *result.vector_iterators_,
                            info,
                            groups,
                            *segment,
                            offsets,
                            distances,
                            prefix,
                            nullptr,
                            &result);
        EXPECT_EQ(offsets.size(), 10);
        EXPECT_EQ(info.search_params_, original_params);
        EXPECT_EQ(info.topk_, 2);
        EXPECT_EQ(info.group_size_, 5);
    }
    // Invalid first-phase tuning must still fail in the backend. Independent
    // completion parameters are not a way to bypass initial validation.
    for (const auto& ef : {knowhere::Json(-1), knowhere::Json("invalid")}) {
        auto info = MakeGroupBySearchInfo(
            vector_field, group_field, knowhere::metric::COSINE);
        info.search_params_ = {{"ef", ef}};
        SearchResult result;
        result.total_data_cnt_ = n;
        EXPECT_THROW(
            SearchOnSealedIndex(
                *schema, entry, info, vectors.data(), nullptr, 1, {}, result),
            SegcoreError);
    }
}

TEST(StrictGroupIvfSearch, IndependentPhaseTwoPreservesSearchParameters) {
    constexpr int64_t n = 2000;
    auto schema = std::make_shared<Schema>();
    auto field = schema->AddDebugField(
        "vector", DataType::VECTOR_FLOAT, kDim, knowhere::metric::COSINE);
    auto group = schema->AddDebugField("group", DataType::INT64);
    auto vectors = MakeCompactVectors(n, kDim);
    auto valid = std::make_unique<bool[]>(n);
    std::fill_n(valid.get(), n, true);
    auto index = BuildNullableVectorIndex(n, kDim, valid.get(), vectors);
    const auto& entry =
        dynamic_cast<const index::IVectorReader&>(*index.reader);
    auto info = MakeGroupBySearchInfo(field, group, knowhere::metric::COSINE);
    info.topk_ = 2;
    info.group_size_ = 5;
    info.search_params_ = {{"nprobe", 1}, {"ef", 2}};
    const auto params = info.search_params_;
    SearchResult result;
    result.total_data_cnt_ = n;
    SearchOnSealedIndex(
        *schema, entry, info, vectors.data(), nullptr, 1, {}, result);
    ASSERT_TRUE(result.CanSearchFilteredVectors());
    auto filter = std::make_shared<TargetBitmap>(n, false);
    (*filter)[0] = true;
    auto completed = result.SearchFilteredVectors(filter, 4);
    ASSERT_TRUE(completed);
    ASSERT_EQ((**completed).seg_offsets_.size(), 4);
    for (auto id : (**completed).seg_offsets_) EXPECT_GT(id, 0);
    const auto phase2 = StrictGroupSearchInfo(info, 4);
    auto expected_params = params;
    expected_params[knowhere::meta::TOPK] = 4;
    expected_params["skip_refine"] = false;
    EXPECT_EQ(phase2.search_params_, expected_params);
    EXPECT_EQ(info.search_params_, params);
}

TEST(SearchOnSealedIndexBitsetLifetime,
     GroupByIteratorMustNotKeepDanglingTransformedBitset) {
    constexpr int64_t total_count = 10000;

    int64_t valid_count = 0;
    auto valid_data = MakeValidData(total_count, valid_count);
    auto vectors = MakeCompactVectors(valid_count, kDim);

    auto schema = std::make_shared<Schema>();
    auto vector_field = schema->AddDebugField(
        "vector", DataType::VECTOR_FLOAT, kDim, knowhere::metric::COSINE, true);
    auto group_by_field = schema->AddDebugField("group_by", DataType::INT8);
    schema->set_primary_field_id(group_by_field);

    auto index_base =
        BuildNullableVectorIndex(total_count, kDim, valid_data.get(), vectors);
    auto* vector_index =
        dynamic_cast<const index::IVectorReader*>(index_base.reader.get());
    ASSERT_NE(vector_index, nullptr);
    AssertNullableReaderMapping(
        *vector_index, total_count, valid_count, valid_data.get());

    auto logical_bitset_bytes = MakeLogicalBitsetBytes(total_count);
    BitsetView logical_bitset(logical_bitset_bytes.data(), total_count);

    std::vector<float> query(vectors.begin(), vectors.begin() + kDim);
    auto search_info = MakeGroupBySearchInfo(
        vector_field, group_by_field, knowhere::metric::COSINE);

    SearchResult search_result;
    SearchOnSealedIndex(*schema,
                        *vector_index,
                        search_info,
                        query.data(),
                        nullptr,
                        1,
                        logical_bitset,
                        search_result);

    // Indexed nullable search now passes the caller's logical bitset directly
    // to Knowhere; there is no Milvus-side transformed bitset to pin.
    AssertVectorIteratorUsableAfterSearchReturns(search_result, valid_count, 0);
    auto additional_filter = MakeAdditionalFilter(total_count);
    AssertSearchUsesCombinedLogicalFilter(
        search_result,
        logical_bitset_bytes,
        additional_filter,
        [&](int64_t offset) { return valid_data[offset]; });

    auto non_strict_search_info = search_info;
    non_strict_search_info.strict_group_size_ = false;
    SearchResult non_strict_result;
    SearchOnSealedIndex(*schema,
                        *vector_index,
                        non_strict_search_info,
                        query.data(),
                        nullptr,
                        1,
                        logical_bitset,
                        non_strict_result);
    EXPECT_FALSE(non_strict_result.CanSearchFilteredVectors());

    auto single_group_result_search_info = search_info;
    single_group_result_search_info.group_size_ = 1;
    SearchResult single_group_result;
    SearchOnSealedIndex(*schema,
                        *vector_index,
                        single_group_result_search_info,
                        query.data(),
                        nullptr,
                        1,
                        logical_bitset,
                        single_group_result);
    EXPECT_FALSE(single_group_result.CanSearchFilteredVectors());

    std::vector<float> two_queries = query;
    two_queries.insert(two_queries.end(), query.begin(), query.end());
    SearchResult multiple_query_result;
    SearchOnSealedIndex(*schema,
                        *vector_index,
                        search_info,
                        two_queries.data(),
                        nullptr,
                        2,
                        logical_bitset,
                        multiple_query_result);
    EXPECT_FALSE(multiple_query_result.CanSearchFilteredVectors());
}

TEST(SearchOnSealedIndexCachePinLifetime,
     GroupByIteratorKeepsReaderAliveAfterSegmentDestruction) {
    constexpr int64_t total_count = 10000;

    int64_t valid_count = 0;
    auto valid_data = MakeValidData(total_count, valid_count);
    auto vectors = MakeCompactVectors(valid_count, kDim);

    auto schema = std::make_shared<Schema>();
    auto vector_field = schema->AddDebugField(
        "vector", DataType::VECTOR_FLOAT, kDim, knowhere::metric::COSINE, true);
    auto group_by_field = schema->AddDebugField("group_by", DataType::INT8);
    auto pk_field = schema->AddDebugField("pk", DataType::INT64);
    schema->set_primary_field_id(pk_field);

    auto index_base =
        BuildNullableVectorIndex(total_count, kDim, valid_data.get(), vectors);
    auto* vector_index =
        dynamic_cast<const index::IVectorReader*>(index_base.reader.get());
    ASSERT_NE(vector_index, nullptr);
    AssertNullableReaderMapping(
        *vector_index, total_count, valid_count, valid_data.get());

    auto load_info = MakeNullableIndexLoadInfo(
        std::move(index_base), vector_field, total_count);
    std::weak_ptr<index::IIndex> owner = load_info.index;
    auto segment =
        BuildIndexSearchSegment(schema, vector_field, total_count, load_info);

    std::vector<float> query(vectors.begin(), vectors.begin() + kDim);
    auto search_info = MakeGroupBySearchInfo(
        vector_field, group_by_field, knowhere::metric::COSINE);

    {
        SearchResult search_result;
        // Deferred iteration must retain the request reader and engine after
        // the segment releases its inventory.
        segment->vector_search(search_info,
                               query.data(),
                               nullptr,
                               1,
                               MAX_TIMESTAMP,
                               BitsetView{},
                               nullptr,
                               search_result);

        ASSERT_TRUE(search_result.vector_iterators_.has_value());
        ASSERT_FALSE(search_result.vector_iterators_->empty());
        load_info.index.reset();
        segment.reset();
        EXPECT_FALSE(owner.expired());
        AssertVectorIteratorUsableAfterSearchReturns(
            search_result, 10, search_result.pinned_bitsets_.size());
    }

    EXPECT_TRUE(owner.expired());
}

TEST(SearchOnSealedIndexCancellation, CreateIndexReaderUsesCallerOpContext) {
    constexpr int64_t total_count = 1000;
    constexpr int64_t topk = 10;

    int64_t valid_count = 0;
    auto valid_data = MakeValidData(total_count, valid_count);
    auto vectors = MakeCompactVectors(valid_count, kDim);

    auto schema = std::make_shared<Schema>();
    auto vector_field = schema->AddDebugField(
        "vector", DataType::VECTOR_FLOAT, kDim, knowhere::metric::COSINE, true);
    auto pk_field = schema->AddDebugField("pk", DataType::INT64);
    schema->set_primary_field_id(pk_field);

    auto index_base =
        BuildNullableVectorIndex(total_count, kDim, valid_data.get(), vectors);

    milvus::OpContext* observed_ctx = nullptr;
    auto load_info = MakeNullableIndexLoadInfo(
        std::move(index_base), vector_field, total_count, &observed_ctx);
    auto segment =
        BuildIndexSearchSegment(schema, vector_field, total_count, load_info);

    SearchInfo search_info;
    search_info.field_id_ = vector_field;
    search_info.topk_ = topk;
    search_info.round_decimal_ = -1;
    search_info.metric_type_ = knowhere::metric::COSINE;
    search_info.search_params_ = knowhere::Json{
        {knowhere::indexparam::NPROBE, "32"},
    };

    folly::CancellationSource source;
    milvus::OpContext op_context(source.getToken());
    SearchResult search_result;
    segment->vector_search(search_info,
                           vectors.data(),
                           nullptr,
                           1,
                           MAX_TIMESTAMP,
                           BitsetView{},
                           &op_context,
                           search_result);

    EXPECT_EQ(observed_ctx, &op_context);
}

TEST(SearchOnSealedIndexNullableNoFilter,
     EmptyBitsetMustNotMaskCompactVectorRows) {
    constexpr int64_t total_count = 1000;
    constexpr int64_t topk = 10;

    int64_t valid_count = 0;
    auto valid_data = MakeValidData(total_count, valid_count);
    auto vectors = MakeCompactVectors(valid_count, kDim);

    auto schema = std::make_shared<Schema>();
    auto vector_field = schema->AddDebugField(
        "vector", DataType::VECTOR_FLOAT, kDim, knowhere::metric::COSINE, true);
    auto pk_field = schema->AddDebugField("pk", DataType::INT64);
    schema->set_primary_field_id(pk_field);

    auto index_base =
        BuildNullableVectorIndex(total_count, kDim, valid_data.get(), vectors);
    auto* vector_index =
        dynamic_cast<const index::IVectorReader*>(index_base.reader.get());
    ASSERT_NE(vector_index, nullptr);
    AssertNullableReaderMapping(
        *vector_index, total_count, valid_count, valid_data.get());

    SearchInfo search_info;
    search_info.field_id_ = vector_field;
    search_info.topk_ = topk;
    search_info.round_decimal_ = -1;
    search_info.metric_type_ = knowhere::metric::COSINE;
    search_info.search_params_ = knowhere::Json{
        {knowhere::indexparam::NPROBE, "32"},
    };

    SearchResult search_result;
    SearchOnSealedIndex(*schema,
                        *vector_index,
                        search_info,
                        vectors.data(),
                        nullptr,
                        1,
                        BitsetView{},
                        search_result);

    ASSERT_EQ(search_result.seg_offsets_.size(), topk);
    auto valid_results = std::count_if(
        search_result.seg_offsets_.begin(),
        search_result.seg_offsets_.end(),
        [](int64_t offset) { return offset != INVALID_SEG_OFFSET; });
    EXPECT_GT(valid_results, 0);
}

TEST(SearchOnSealedIndexNullableIteratorNoFilter,
     EmptyBitsetMustNotMaskCompactVectorRows) {
    constexpr int64_t total_count = 1000;
    constexpr int64_t batch_size = 10;

    int64_t valid_count = 0;
    auto valid_data = MakeValidData(total_count, valid_count);
    auto vectors = MakeCompactVectors(valid_count, kDim);

    auto schema = std::make_shared<Schema>();
    auto vector_field = schema->AddDebugField(
        "vector", DataType::VECTOR_FLOAT, kDim, knowhere::metric::COSINE, true);
    auto pk_field = schema->AddDebugField("pk", DataType::INT64);
    schema->set_primary_field_id(pk_field);

    auto index_base =
        BuildNullableVectorIndex(total_count, kDim, valid_data.get(), vectors);
    auto* vector_index =
        dynamic_cast<const index::IVectorReader*>(index_base.reader.get());
    ASSERT_NE(vector_index, nullptr);
    AssertNullableReaderMapping(
        *vector_index, total_count, valid_count, valid_data.get());

    SearchInfo search_info;
    search_info.field_id_ = vector_field;
    search_info.topk_ = batch_size;
    search_info.round_decimal_ = -1;
    search_info.metric_type_ = knowhere::metric::COSINE;
    search_info.search_params_ = knowhere::Json{
        {knowhere::indexparam::NPROBE, "32"},
    };
    search_info.iterator_v2_info_ =
        SearchIteratorV2Info{.batch_size = batch_size};

    SearchResult search_result;
    SearchOnSealedIndex(*schema,
                        *vector_index,
                        search_info,
                        vectors.data(),
                        nullptr,
                        1,
                        BitsetView{},
                        search_result);

    ASSERT_EQ(search_result.seg_offsets_.size(), batch_size);
    auto valid_results = std::count_if(
        search_result.seg_offsets_.begin(),
        search_result.seg_offsets_.end(),
        [](int64_t offset) { return offset != INVALID_SEG_OFFSET; });
    EXPECT_GT(valid_results, 0);
}

TEST(SearchOnGrowingBitsetLifetime,
     GroupByIteratorMustNotKeepDanglingTransformedBitset) {
    constexpr int64_t total_count = 512;

    auto schema = std::make_shared<Schema>();
    auto vector_field = schema->AddDebugField(
        "vector", DataType::VECTOR_FLOAT, kDim, knowhere::metric::L2, true);
    auto group_by_field = schema->AddDebugField("group_by", DataType::INT64);
    schema->set_primary_field_id(group_by_field);

    auto dataset = segcore::DataGen(schema,
                                    total_count,
                                    /*seed=*/42,
                                    /*ts_offset=*/0,
                                    /*repeat_count=*/1,
                                    /*array_len=*/10,
                                    /*group_count=*/1,
                                    /*random_pk=*/false,
                                    /*random_val=*/true,
                                    /*random_valid=*/false,
                                    /*null_percent=*/10);
    const auto& vector_data = FindFieldData(dataset, vector_field);
    auto valid_count = CountValidRows(vector_data, total_count);
    ASSERT_GT(valid_count, 0);
    ASSERT_LT(valid_count, total_count);
    const auto& row_validity = GetFieldDataRowValidData(vector_data);
    ASSERT_EQ(row_validity.size(), total_count);

    auto segment = segcore::CreateGrowingSegment(schema, empty_index_meta);
    auto reserved_offset = segment->PreInsert(total_count);
    segment->Insert(reserved_offset,
                    total_count,
                    dataset.row_ids_.data(),
                    dataset.timestamps_.data(),
                    std::make_shared<InsertRecordProto>(*dataset.raw_));
    auto* growing_segment =
        dynamic_cast<segcore::SegmentGrowingImpl*>(segment.get());
    ASSERT_NE(growing_segment, nullptr);

    auto logical_bitset_bytes = MakeLogicalBitsetBytes(total_count);
    BitsetView logical_bitset(logical_bitset_bytes.data(), total_count);

    const auto& vectors = vector_data.vectors().float_vector().data();
    ASSERT_GE(vectors.size(), kDim);
    auto search_info = MakeGroupBySearchInfo(
        vector_field, group_by_field, knowhere::metric::L2);

    SearchResult search_result;
    SearchOnGrowing(*growing_segment,
                    search_info,
                    vectors.data(),
                    nullptr,
                    1,
                    MAX_TIMESTAMP,
                    logical_bitset,
                    nullptr,
                    search_result);

    ASSERT_EQ(search_result.resource_pins_.size(), 1);
    AssertVectorIteratorUsableAfterSearchReturns(search_result, valid_count, 0);
    auto additional_filter = MakeAdditionalFilter(total_count);
    AssertSearchUsesCombinedLogicalFilter(
        search_result,
        logical_bitset_bytes,
        additional_filter,
        [&](int64_t offset) { return row_validity.Get(offset); });

    search_result.vector_iterators_.reset();

    // The storage reference outlives SearchOnGrowing and is released wherever
    // the SearchResult happens to die -- which is why it is shared ownership
    // of the chunk container and not a lock (shared ownership of a
    // shared_mutex is bound to the locking thread). Drop it from a different
    // thread to keep that requirement covered.
    auto pins = std::move(search_result.resource_pins_);
    std::async(std::launch::async, [pins = std::move(pins)]() mutable {
        pins.clear();
    }).get();
}

// An empty BitsetView means "no filter", not "zero rows". Clamping the
// visible-row bound to bitset.size() therefore zeroes it, and a nullable
// vector field -- whose branch resolves the bound through the offset mapping
// -- comes back with an empty result instead of every visible row.
TEST(SearchOnGrowingBitsetLifetime, NullableGrowingEmptyBitsetMeansNoFilter) {
    constexpr int64_t total_count = 512;

    auto schema = std::make_shared<Schema>();
    auto vector_field = schema->AddDebugField(
        "vector", DataType::VECTOR_FLOAT, kDim, knowhere::metric::L2, true);
    auto pk_field = schema->AddDebugField("pk", DataType::INT64);
    schema->set_primary_field_id(pk_field);

    auto dataset = segcore::DataGen(schema,
                                    total_count,
                                    /*seed=*/42,
                                    /*ts_offset=*/0,
                                    /*repeat_count=*/1,
                                    /*array_len=*/10,
                                    /*group_count=*/1,
                                    /*random_pk=*/false,
                                    /*random_val=*/true,
                                    /*random_valid=*/false,
                                    /*null_percent=*/10);
    const auto& vector_data = FindFieldData(dataset, vector_field);
    auto valid_count = CountValidRows(vector_data, total_count);
    ASSERT_GT(valid_count, 0);

    auto segment = segcore::CreateGrowingSegment(schema, empty_index_meta);
    auto reserved_offset = segment->PreInsert(total_count);
    segment->Insert(reserved_offset,
                    total_count,
                    dataset.row_ids_.data(),
                    dataset.timestamps_.data(),
                    std::make_shared<InsertRecordProto>(*dataset.raw_));
    auto* growing_segment =
        dynamic_cast<segcore::SegmentGrowingImpl*>(segment.get());
    ASSERT_NE(growing_segment, nullptr);

    const auto& vectors = vector_data.vectors().float_vector().data();
    ASSERT_GE(vectors.size(), kDim);

    SearchInfo search_info;
    search_info.field_id_ = vector_field;
    search_info.topk_ = kTopK;
    search_info.round_decimal_ = -1;
    search_info.metric_type_ = knowhere::metric::L2;
    search_info.search_params_ = knowhere::Json{
        {knowhere::indexparam::NPROBE, "32"},
    };
    // The plan layer froze the visible-row bound; the kernel must carry it
    // through instead of re-deriving one from the (absent) bitset.
    search_info.active_count_ = total_count;

    SearchResult search_result;
    SearchOnGrowing(*growing_segment,
                    search_info,
                    vectors.data(),
                    nullptr,
                    1,
                    MAX_TIMESTAMP,
                    BitsetView{},
                    nullptr,
                    search_result);

    auto matched = std::count_if(
        search_result.seg_offsets_.begin(),
        search_result.seg_offsets_.end(),
        [](int64_t offset) { return offset != INVALID_SEG_OFFSET; });
    EXPECT_GT(matched, 0)
        << "an empty bitset must not be read as zero visible rows";
}

TEST(SearchOnGrowingNullableRawBruteForce,
     KnnUsesLogicalBitsetAndResultIdsAcrossIdMapChunks) {
    auto fixture = MakeNullableRawVectorFixture();
    auto search_info = MakeNullableRawVectorSearchInfo(fixture.vector_field, 1);
    auto result = SearchGrowingNullableRawBruteForce(fixture, search_info);

    ASSERT_EQ(result.seg_offsets_.size(), 1);
    ExpectTargetReturnedAndFilteredSkipped(
        result, fixture.target_logical, fixture.filtered_logical);
}

TEST(SearchOnGrowingNullableRawBruteForce,
     RangeSearchUsesLogicalBitsetAndResultIdsAcrossIdMapChunks) {
    auto fixture = MakeNullableRawVectorFixture();
    auto search_info =
        MakeNullableRawVectorSearchInfo(fixture.vector_field, 2, 0.01F);
    auto result = SearchGrowingNullableRawBruteForce(fixture, search_info);

    ASSERT_EQ(result.seg_offsets_.size(), 2);
    ExpectTargetReturnedAndFilteredSkipped(
        result, fixture.target_logical, fixture.filtered_logical);
}

TEST(SearchOnGrowingNullableRawBruteForce,
     IteratorUsesLogicalBitsetAndResultIdsAcrossIdMapChunks) {
    auto fixture = MakeNullableRawVectorFixture();
    auto search_info = MakeNullableRawVectorSearchInfo(
        fixture.vector_field, 1, std::nullopt, true);
    auto result = SearchGrowingNullableRawBruteForce(fixture, search_info);

    ASSERT_EQ(result.seg_offsets_.size(), 1);
    ExpectTargetReturnedAndFilteredSkipped(
        result, fixture.target_logical, fixture.filtered_logical);
}

TEST(SearchOnGrowingNullableRawBruteForce,
     VectorArrayRowSearchReturnsLogicalIds) {
    constexpr int64_t dim = 2;
    constexpr int64_t row_count = 4;

    auto schema = std::make_shared<Schema>();
    auto pk_field = schema->AddDebugField("pk", DataType::INT64);
    auto vector_field =
        schema->AddDebugVectorArrayField("emb",
                                         DataType::VECTOR_FLOAT,
                                         dim,
                                         knowhere::metric::MAX_SIM_COSINE,
                                         true);
    schema->set_primary_field_id(pk_field);

    auto& config = segcore::SegcoreConfig::default_config();
    segcore::ScopedSegcoreConfigRestore config_restore(config);
    config.set_chunk_rows(1024);
    config.set_enable_interim_segment_index(false);

    auto segment =
        segcore::CreateGrowingSegment(schema, empty_index_meta, 0, config);

    auto insert_data = std::make_unique<InsertRecordProto>();
    insert_data->set_num_rows(row_count);

    auto pk_data = insert_data->add_fields_data();
    pk_data->set_field_id(pk_field.get());
    pk_data->set_type(proto::schema::DataType::Int64);
    for (int64_t pk = 0; pk < row_count; ++pk) {
        pk_data->mutable_scalars()->mutable_long_data()->add_data(pk);
    }

    auto array_data = insert_data->add_fields_data();
    array_data->set_field_id(vector_field.get());
    array_data->set_type(proto::schema::DataType::ArrayOfVector);
    array_data->add_valid_data(false);
    array_data->add_valid_data(true);
    array_data->add_valid_data(true);
    array_data->add_valid_data(true);
    array_data->mutable_vectors()->set_dim(dim);
    auto vector_array = array_data->mutable_vectors()->mutable_vector_array();
    vector_array->set_dim(dim);
    vector_array->set_element_type(proto::schema::DataType::FloatVector);

    auto empty_row = vector_array->add_data();
    empty_row->set_dim(dim);
    empty_row->mutable_float_vector();

    auto target_row = vector_array->add_data();
    target_row->set_dim(dim);
    target_row->mutable_float_vector()->add_data(1.0F);
    target_row->mutable_float_vector()->add_data(0.0F);

    auto control_row = vector_array->add_data();
    control_row->set_dim(dim);
    control_row->mutable_float_vector()->add_data(0.0F);
    control_row->mutable_float_vector()->add_data(1.0F);

    std::vector<idx_t> row_ids(row_count);
    std::iota(row_ids.begin(), row_ids.end(), 0);
    std::vector<Timestamp> timestamps(row_count, 100);
    auto reserved_offset = segment->PreInsert(row_count);
    segment->Insert(reserved_offset,
                    row_count,
                    row_ids.data(),
                    timestamps.data(),
                    std::make_shared<InsertRecordProto>(*insert_data));

    auto* growing_segment =
        dynamic_cast<segcore::SegmentGrowingImpl*>(segment.get());
    ASSERT_NE(growing_segment, nullptr);

    SearchInfo search_info;
    search_info.field_id_ = vector_field;
    search_info.topk_ = 2;
    search_info.round_decimal_ = -1;
    search_info.metric_type_ = knowhere::metric::MAX_SIM_COSINE;
    search_info.search_params_ = knowhere::Json{
        {knowhere::meta::METRIC_TYPE, knowhere::metric::MAX_SIM_COSINE}};
    search_info.active_count_ = row_count;

    std::vector<float> query{1.0F, 0.0F};
    std::vector<size_t> query_offsets{0, 1};

    SearchResult result;
    SearchOnGrowing(*growing_segment,
                    search_info,
                    query.data(),
                    query_offsets.data(),
                    1,
                    MAX_TIMESTAMP,
                    BitsetView{},
                    nullptr,
                    result);

    ASSERT_EQ(result.seg_offsets_.size(), 2);
    EXPECT_EQ(result.seg_offsets_[0], 2);
    EXPECT_EQ(result.seg_offsets_[1], 3);
}

void
AssertDirectGrowingFallbackUsesACompatibleSnapshot(bool iterator_v2) {
    constexpr int64_t initial_count = 64;
    constexpr int64_t appended_count = 1;

    auto schema = std::make_shared<Schema>();
    auto vector_field = schema->AddDebugField(
        "vector", DataType::VECTOR_FLOAT, kDim, knowhere::metric::L2);
    auto pk_field = schema->AddDebugField("pk", DataType::INT64);
    schema->set_primary_field_id(pk_field);

    auto& config = segcore::SegcoreConfig::default_config();
    segcore::ScopedSegcoreConfigRestore config_restore(config);
    config.set_chunk_rows(64);
    config.set_enable_interim_segment_index(false);
    auto segment =
        segcore::CreateGrowingSegment(schema, empty_index_meta, 0, config);
    auto initial_data = segcore::DataGen(schema, initial_count);
    auto initial_offset = segment->PreInsert(initial_count);
    segment->Insert(initial_offset,
                    initial_count,
                    initial_data.row_ids_.data(),
                    initial_data.timestamps_.data(),
                    std::make_shared<InsertRecordProto>(*initial_data.raw_));

    auto appended_data =
        segcore::DataGen(schema, appended_count, 43, initial_count);
    auto appended_offset = segment->PreInsert(appended_count);

    auto* growing_segment =
        dynamic_cast<segcore::SegmentGrowingImpl*>(segment.get());
    ASSERT_NE(growing_segment, nullptr);

    SearchInfo search_info;
    search_info.field_id_ = vector_field;
    search_info.topk_ = kTopK;
    search_info.round_decimal_ = -1;
    search_info.metric_type_ = knowhere::metric::L2;
    search_info.search_params_ = knowhere::Json{
        {knowhere::indexparam::NPROBE, "32"},
    };
    ASSERT_EQ(search_info.active_count_, -1);
    if (iterator_v2) {
        SearchIteratorV2Info iterator_info;
        iterator_info.batch_size = kTopK;
        search_info.iterator_v2_info_ = iterator_info;
    }

    const auto& vector_data = FindFieldData(initial_data, vector_field);
    const auto& vectors = vector_data.vectors().float_vector().data();
    ASSERT_GE(vectors.size(), kDim);

    class SnapshotGate {
     public:
        void
        BlockAfterAcquire() {
            std::unique_lock lock(mutex_);
            acquired_ = true;
            cv_.notify_all();
            cv_.wait(lock, [this] { return released_; });
        }

        bool
        WaitUntilAcquired(std::chrono::seconds timeout) {
            std::unique_lock lock(mutex_);
            return cv_.wait_for(lock, timeout, [this] { return acquired_; });
        }

        void
        Release() {
            std::lock_guard lock(mutex_);
            released_ = true;
            cv_.notify_all();
        }

     private:
        std::mutex mutex_;
        std::condition_variable cv_;
        bool acquired_ = false;
        bool released_ = false;
    } gate;

    SetSearchOnGrowingAfterChunkSnapshotHookForTest(
        [&gate] { gate.BlockAfterAcquire(); });
    auto search_future = std::async(std::launch::async, [&] {
        auto result = std::make_shared<SearchResult>();
        SearchOnGrowing(*growing_segment,
                        search_info,
                        vectors.data(),
                        nullptr,
                        1,
                        MAX_TIMESTAMP,
                        BitsetView{},
                        nullptr,
                        *result);
        return result;
    });
    auto cleanup = folly::makeGuard([&] {
        gate.Release();
        SetSearchOnGrowingAfterChunkSnapshotHookForTest(nullptr);
    });

    ASSERT_TRUE(gate.WaitUntilAcquired(std::chrono::seconds(10)))
        << "search did not reach the post-snapshot synchronization point";

    // The search is holding a one-chunk snapshot. Publish and acknowledge one
    // more row, which creates chunk 1. The old ordering read active_count here
    // and then tried to address chunk 1 through the old snapshot. The fixed
    // ordering already froze active_count at initial_count before the hook.
    segment->Insert(appended_offset,
                    appended_count,
                    appended_data.row_ids_.data(),
                    appended_data.timestamps_.data(),
                    std::make_shared<InsertRecordProto>(*appended_data.raw_));
    ASSERT_EQ(segment->get_row_count(), initial_count + appended_count);

    gate.Release();
    auto search_result = search_future.get();
    ASSERT_NE(search_result, nullptr);
    EXPECT_EQ(search_result->total_nq_, 1);
    auto matched = std::count_if(
        search_result->seg_offsets_.begin(),
        search_result->seg_offsets_.end(),
        [](int64_t offset) { return offset != INVALID_SEG_OFFSET; });
    EXPECT_GT(matched, 0);
    for (auto offset : search_result->seg_offsets_) {
        if (offset != INVALID_SEG_OFFSET) {
            EXPECT_LT(offset, initial_count)
                << "the fallback bound must stay on the pre-insert prefix";
        }
    }
}

// Direct/legacy callers leave active_count_ unset. Pause immediately after the
// one-chunk snapshot is acquired, then publish and ack a row in chunk 1. These
// tests fail with the old snapshot-before-bound ordering and cover both paths
// that consume the frozen pair.
TEST(SearchOnGrowingSnapshot,
     DirectCallerInsertAfterSnapshotIsSafeForBruteForce) {
    AssertDirectGrowingFallbackUsesACompatibleSnapshot(false);
}

TEST(SearchOnGrowingSnapshot,
     DirectCallerInsertAfterSnapshotIsSafeForIteratorV2) {
    AssertDirectGrowingFallbackUsesACompatibleSnapshot(true);
}

// Pins the legacy synchronous growing-index build: this helper asserts
// SyncDataWithIndex() right after the threshold-crossing insert, which is a
// statement about bitset lifetime with a synced index, not about build
// timing. When asyncGrowingBuild is enabled, the sync flag flips later on a
// background thread; async build semantics are covered by
// GrowingIndexAsyncBuildTest.
class ScopedSyncGrowingBuild {
 public:
    explicit ScopedSyncGrowingBuild(segcore::SegcoreConfig& config)
        : config_(config),
          previous_(config.get_enable_async_growing_index_build()) {
        config_.set_enable_async_growing_index_build(false);
    }
    ~ScopedSyncGrowingBuild() {
        config_.set_enable_async_growing_index_build(previous_);
    }
    ScopedSyncGrowingBuild(const ScopedSyncGrowingBuild&) = delete;
    ScopedSyncGrowingBuild&
    operator=(const ScopedSyncGrowingBuild&) = delete;

 private:
    segcore::SegcoreConfig& config_;
    bool previous_;
};

void
AssertGrowingIndexEmptyBitsetHonorsPlannedPrefix(bool nullable) {
    constexpr int64_t initial_count = 64;
    constexpr int64_t appended_count = 32;
    SCOPED_TRACE(nullable ? "nullable" : "non-nullable");
    ScopedSyncGrowingBuild sync_build(segcore::SegcoreConfig::default_config());

    auto schema = std::make_shared<Schema>();
    auto vector_field = schema->AddDebugField(
        "vector", DataType::VECTOR_FLOAT, kDim, knowhere::metric::L2, nullable);
    auto pk_field = schema->AddDebugField("pk", DataType::INT64);
    schema->set_primary_field_id(pk_field);

    std::map<std::string, std::string> index_params = {
        {"index_type", knowhere::IndexEnum::INDEX_FAISS_IVFFLAT},
        {"metric_type", knowhere::metric::L2},
        {"nlist", "1"}};
    std::map<std::string, std::string> type_params = {
        {"dim", std::to_string(kDim)}};
    FieldIndexMeta field_index_meta(
        vector_field, std::move(index_params), std::move(type_params));
    std::map<FieldId, FieldIndexMeta> field_map = {
        {vector_field, field_index_meta}};
    IndexMetaPtr index_meta =
        std::make_shared<CollectionIndexMeta>(100, std::move(field_map));

    auto& config = segcore::SegcoreConfig::default_config();
    segcore::ScopedSegcoreConfigRestore config_restore(config);
    segcore::InterimIndexConfigForTest interim_config;
    interim_config.chunk_rows = 64;
    interim_config.nlist = 1;
    interim_config.nprobe = 1;
    interim_config.dense_vector_interim_index_type =
        knowhere::IndexEnum::INDEX_FAISS_IVFFLAT_CC;
    segcore::ApplyInterimIndexConfigForTest(interim_config, config);

    auto segment = segcore::CreateGrowingSegment(schema, index_meta, 0, config);
    auto first = segcore::DataGen(schema,
                                  initial_count,
                                  /*seed=*/42,
                                  /*ts_offset=*/0,
                                  /*repeat_count=*/1,
                                  /*array_len=*/10,
                                  /*group_count=*/1,
                                  /*random_pk=*/false,
                                  /*random_val=*/true,
                                  /*random_valid=*/false,
                                  /*null_percent=*/10);
    auto offset = segment->PreInsert(initial_count);
    segment->Insert(offset,
                    initial_count,
                    first.row_ids_.data(),
                    first.timestamps_.data(),
                    std::make_shared<InsertRecordProto>(*first.raw_));

    auto* growing_segment =
        dynamic_cast<segcore::SegmentGrowingImpl*>(segment.get());
    ASSERT_NE(growing_segment, nullptr);
    const auto planned_index_pin =
        growing_segment->PinGrowingIndex(nullptr, vector_field);
    ASSERT_TRUE(planned_index_pin);
    ASSERT_NE(
        dynamic_cast<const index::IVectorReader*>(&planned_index_pin.Reader()),
        nullptr);
    ASSERT_EQ(planned_index_pin.CoveredRowEnd(), initial_count);
    const auto planned_count = growing_segment->get_row_count();
    ASSERT_EQ(planned_count, initial_count);

    auto appended = segcore::DataGen(schema,
                                     appended_count,
                                     /*seed=*/84,
                                     /*ts_offset=*/initial_count,
                                     /*repeat_count=*/1,
                                     /*array_len=*/10,
                                     /*group_count=*/1,
                                     /*random_pk=*/false,
                                     /*random_val=*/true,
                                     /*random_valid=*/false,
                                     /*null_percent=*/10);
    DataArray* appended_vectors = nullptr;
    for (int i = 0; i < appended.raw_->fields_data_size(); ++i) {
        auto* field_data = appended.raw_->mutable_fields_data(i);
        if (field_data->field_id() == vector_field.get()) {
            appended_vectors = field_data;
            break;
        }
    }
    ASSERT_NE(appended_vectors, nullptr);
    auto* appended_values = appended_vectors->mutable_vectors()
                                ->mutable_float_vector()
                                ->mutable_data();
    ASSERT_GE(appended_values->size(), kDim);
    for (int i = 0; i < appended_values->size(); ++i) {
        appended_values->Set(i, 10000.0F + static_cast<float>(i % kDim));
    }
    std::vector<float> appended_query(kDim);
    std::copy_n(appended_values->begin(), kDim, appended_query.data());

    offset = segment->PreInsert(appended_count);
    segment->Insert(offset,
                    appended_count,
                    appended.row_ids_.data(),
                    appended.timestamps_.data(),
                    std::make_shared<InsertRecordProto>(*appended.raw_));
    ASSERT_EQ(growing_segment->get_row_count(), initial_count + appended_count);
    const auto appended_index_pin =
        growing_segment->PinGrowingIndex(nullptr, vector_field);
    ASSERT_TRUE(appended_index_pin);
    ASSERT_EQ(appended_index_pin.CoveredRowEnd(),
              initial_count + appended_count);
    EXPECT_EQ(planned_index_pin.CoveredRowEnd(), planned_count);

    SearchInfo search_info;
    search_info.field_id_ = vector_field;
    search_info.topk_ = 1;
    search_info.round_decimal_ = -1;
    search_info.metric_type_ = knowhere::metric::L2;
    search_info.search_params_ = knowhere::Json{
        {knowhere::indexparam::NPROBE, "1"},
    };
    search_info.active_count_ = planned_count;

    SearchResult search_result;
    SearchOnGrowing(*growing_segment,
                    search_info,
                    appended_query.data(),
                    nullptr,
                    1,
                    MAX_TIMESTAMP,
                    BitsetView{},
                    nullptr,
                    search_result);

    ASSERT_EQ(search_result.seg_offsets_.size(), 1);
    ASSERT_NE(search_result.seg_offsets_[0], INVALID_SEG_OFFSET);
    EXPECT_LT(search_result.seg_offsets_[0], planned_count)
        << "the growing index returned a row appended after the query's "
           "visible prefix was frozen";
}

// Freeze a query at the first acknowledged prefix, then append another batch
// before the index search starts.  The second batch is fully acknowledged here
// to make the regression deterministic; it represents the same index state a
// concurrent insert exposes before its final ack.  An empty bitset must mean
// "no predicate" inside the frozen prefix, not IDSelectorAll over the index's
// latest row count.
TEST(SearchOnGrowingBitsetLifetime,
     NullableGrowingIndexEmptyBitsetHonorsPlannedPrefix) {
    AssertGrowingIndexEmptyBitsetHonorsPlannedPrefix(true);
}

TEST(SearchOnGrowingBitsetLifetime,
     NonNullableGrowingIndexEmptyBitsetHonorsPlannedPrefix) {
    AssertGrowingIndexEmptyBitsetHonorsPlannedPrefix(false);
}

TEST(SearchOnSealedColumnCancellation,
     LazyMaterializationUsesCallerContextAndAllowsRetry) {
    for (auto [nullable, prefetch] : {std::pair{false, false},
                                      std::pair{false, true},
                                      std::pair{true, false},
                                      std::pair{true, true}}) {
        SCOPED_TRACE(nullable);
        SCOPED_TRACE(prefetch);
        constexpr int64_t num_rows = 3;
        constexpr int64_t dim = 2;
        Schema schema;
        const auto field_id = schema.AddDebugField("vector",
                                                   DataType::VECTOR_FLOAT,
                                                   dim,
                                                   knowhere::metric::L2,
                                                   nullable);
        const std::vector<float> vectors =
            nullable ? std::vector<float>{0, 0, 2, 0}
                     : std::vector<float>{0, 0, 1, 0, 2, 0};
        const size_t bitmap_bytes = nullable ? 1 : 0;
        std::vector<char> buffer(bitmap_bytes + vectors.size() * sizeof(float));
        if (nullable) {
            buffer[0] = 0b00000101;
        }
        std::memcpy(buffer.data() + bitmap_bytes,
                    vectors.data(),
                    vectors.size() * sizeof(float));
        auto chunk = std::make_shared<FixedWidthChunk>(
            num_rows,
            dim,
            buffer.data(),
            buffer.size(),
            sizeof(float),
            nullable,
            std::make_shared<ChunkMmapGuard>(nullptr, 0, ""));
        int factory_calls = 0;
        OpContext* observed_ctx = nullptr;
        auto group = std::make_shared<ChunkedColumnGroup>(
            num_rows, 1, [&](OpContext* op_ctx) {
                observed_ctx = op_ctx;
                ++factory_calls;
                segcore::CheckCancellation(op_ctx, 1, "lazy vector search");
                std::unordered_map<FieldId, std::shared_ptr<Chunk>> fields;
                fields.emplace(field_id, chunk);
                std::vector<std::unique_ptr<GroupChunk>> chunks;
                chunks.push_back(std::make_unique<GroupChunk>(fields));
                return std::make_unique<TestGroupChunkTranslator>(
                    1,
                    std::vector<int64_t>{num_rows},
                    nullable ? "lazy-nullable-search-ctx" : "lazy-search-ctx",
                    std::move(chunks));
            });
        std::shared_ptr<ChunkStorage> column =
            std::make_shared<ProxyChunkColumn>(
                group, field_id, schema[field_id]);
        auto search_info = MakeNullableRawVectorSearchInfo(field_id, 2);
        if (prefetch) {
            search_info.prefetch_group_ = 42;
        }
        const std::vector<float> query_vector{2, 0};
        auto search = [&](OpContext* op_ctx) {
            SearchResult result;
            SearchOnSealedColumn(schema,
                                 column.get(),
                                 search_info,
                                 {},
                                 query_vector.data(),
                                 nullptr,
                                 1,
                                 num_rows,
                                 BitsetView{},
                                 op_ctx,
                                 result);
            return result;
        };

        folly::CancellationSource cancelled;
        cancelled.requestCancellation();
        OpContext cancelled_ctx(cancelled.getToken());
        try {
            search(&cancelled_ctx);
            FAIL() << "expected cancelled lazy vector initialization";
        } catch (const SegcoreError& error) {
            EXPECT_EQ(error.get_error_code(), ErrorCode::FollyCancel);
        }
        EXPECT_EQ(observed_ctx, &cancelled_ctx);
        EXPECT_FALSE(group->IsMaterialized());
        EXPECT_FALSE(column->GetOffsetMapping().IsEnabled());
        EXPECT_EQ(factory_calls, 1);

        OpContext fresh_ctx;
        auto result = search(&fresh_ctx);
        EXPECT_EQ(observed_ctx, &fresh_ctx);
        EXPECT_TRUE(group->IsMaterialized());
        EXPECT_EQ(factory_calls, 2);
        ASSERT_EQ(result.seg_offsets_.size(), 2);
        EXPECT_EQ(result.seg_offsets_[0], 2);
        EXPECT_EQ(result.seg_offsets_[1], nullable ? 0 : 1);
        ASSERT_EQ(result.distances_.size(), 2);
        EXPECT_FLOAT_EQ(result.distances_[0], 0);
        EXPECT_FLOAT_EQ(result.distances_[1], nullable ? 4 : 1);
        if (nullable) {
            const auto& mapping = column->GetOffsetMapping();
            EXPECT_TRUE(mapping.IsEnabled());
            EXPECT_EQ(mapping.GetValidCount(), 2);
            EXPECT_EQ(mapping.GetPhysicalOffset(1), -1);
            EXPECT_EQ(mapping.GetPhysicalOffset(2), 1);
        }
    }
}

TEST(SearchOnSealedColumnNullableRawBruteForce,
     KnnUsesLogicalBitsetAndResultIds) {
    auto fixture = MakeNullableRawVectorFixture();
    auto search_info = MakeNullableRawVectorSearchInfo(fixture.vector_field, 1);
    auto result = SearchSealedNullableRawBruteForce(fixture, search_info);

    ASSERT_EQ(result.seg_offsets_.size(), 1);
    ExpectTargetReturnedAndFilteredSkipped(
        result, fixture.target_logical, fixture.filtered_logical);
}

TEST(SearchOnSealedColumnNullableRawBruteForce,
     KnnUsesLogicalBitsetAndResultIdsAcrossPhysicalChunks) {
    auto fixture = MakeNullableRawVectorFixture();
    auto search_info = MakeNullableRawVectorSearchInfo(fixture.vector_field, 1);
    auto result =
        SearchSealedNullableRawBruteForce(fixture, search_info, {700, 700});

    ASSERT_EQ(result.seg_offsets_.size(), 1);
    ExpectTargetReturnedAndFilteredSkipped(
        result, fixture.target_logical, fixture.filtered_logical);
}

TEST(SearchOnSealedColumnNullableRawBruteForce,
     PrefetchedChunksPreserveFilteredTopKAndDistances) {
    auto fixture = MakeNullableRawVectorFixture();
    auto info = MakeNullableRawVectorSearchInfo(fixture.vector_field, 3);
    const std::vector<int64_t> chunks{256, 257, 511, 376};
    auto expected = SearchSealedNullableRawBruteForce(fixture, info, chunks);
    info.prefetch_group_ = 42;
    auto actual = SearchSealedNullableRawBruteForce(fixture, info, chunks);
    ExpectTargetReturnedAndFilteredSkipped(
        actual, fixture.target_logical, fixture.filtered_logical);
    EXPECT_EQ(actual.seg_offsets_, expected.seg_offsets_);
    EXPECT_EQ(actual.distances_, expected.distances_);
}

TEST(SearchOnSealedColumnNullableRawBruteForce,
     RangeSearchUsesLogicalBitsetAndResultIds) {
    auto fixture = MakeNullableRawVectorFixture();
    auto search_info =
        MakeNullableRawVectorSearchInfo(fixture.vector_field, 2, 0.01F);
    auto result = SearchSealedNullableRawBruteForce(fixture, search_info);

    ASSERT_EQ(result.seg_offsets_.size(), 2);
    ExpectTargetReturnedAndFilteredSkipped(
        result, fixture.target_logical, fixture.filtered_logical);
}

TEST(SearchOnSealedColumnNullableRawBruteForce,
     RangeSearchUsesLogicalBitsetAndResultIdsAcrossPhysicalChunks) {
    auto fixture = MakeNullableRawVectorFixture();
    auto search_info =
        MakeNullableRawVectorSearchInfo(fixture.vector_field, 2, 0.01F);
    auto result =
        SearchSealedNullableRawBruteForce(fixture, search_info, {700, 700});

    ASSERT_EQ(result.seg_offsets_.size(), 2);
    ExpectTargetReturnedAndFilteredSkipped(
        result, fixture.target_logical, fixture.filtered_logical);
}

TEST(SearchOnSealedColumnNullableRawBruteForce,
     IteratorUsesLogicalBitsetAndResultIds) {
    auto fixture = MakeNullableRawVectorFixture();
    auto search_info = MakeNullableRawVectorSearchInfo(
        fixture.vector_field, 1, std::nullopt, true);
    auto result = SearchSealedNullableRawBruteForce(fixture, search_info);

    ASSERT_EQ(result.seg_offsets_.size(), 1);
    ExpectTargetReturnedAndFilteredSkipped(
        result, fixture.target_logical, fixture.filtered_logical);
}

TEST(SearchOnSealedColumnNullableRawBruteForce,
     IteratorUsesLogicalBitsetAndResultIdsAcrossPhysicalChunks) {
    auto fixture = MakeNullableRawVectorFixture();
    auto search_info = MakeNullableRawVectorSearchInfo(
        fixture.vector_field, 1, std::nullopt, true);
    auto result =
        SearchSealedNullableRawBruteForce(fixture, search_info, {700, 700});

    ASSERT_EQ(result.seg_offsets_.size(), 1);
    ExpectTargetReturnedAndFilteredSkipped(
        result, fixture.target_logical, fixture.filtered_logical);
}

TEST(SearchOnSealedColumnBitsetLifetime,
     GroupByIteratorMustNotKeepDanglingTransformedBitset) {
    constexpr int64_t total_count = 512;

    int64_t valid_count = 0;
    auto valid_data = MakeValidData(total_count, valid_count);
    auto vectors = MakeCompactVectors(valid_count, kDim);

    auto schema = std::make_shared<Schema>();
    auto vector_field = schema->AddDebugField(
        "vector", DataType::VECTOR_FLOAT, kDim, knowhere::metric::L2, true);
    auto group_by_field = schema->AddDebugField("group_by", DataType::INT8);
    schema->set_primary_field_id(group_by_field);

    std::vector<std::vector<char>> chunk_buffers;
    auto column = BuildNullableFloatVectorColumn((*schema)[vector_field],
                                                 total_count,
                                                 kDim,
                                                 valid_data.get(),
                                                 vectors,
                                                 chunk_buffers);
    ASSERT_TRUE(column->GetOffsetMapping().IsEnabled());
    ASSERT_EQ(column->GetOffsetMapping().GetValidCount(), valid_count);

    auto logical_bitset_bytes = MakeLogicalBitsetBytes(total_count);
    BitsetView logical_bitset(logical_bitset_bytes.data(), total_count);

    auto search_info = MakeGroupBySearchInfo(
        vector_field, group_by_field, knowhere::metric::L2);

    SearchResult search_result;
    SearchOnSealedColumn(*schema,
                         column.get(),
                         search_info,
                         std::map<std::string, std::string>{},
                         vectors.data(),
                         nullptr,
                         1,
                         total_count,
                         logical_bitset,
                         nullptr,
                         search_result);

    AssertVectorIteratorUsableAfterSearchReturns(search_result, valid_count, 0);
    auto additional_filter = MakeAdditionalFilter(total_count);
    AssertSearchUsesCombinedLogicalFilter(
        search_result,
        logical_bitset_bytes,
        additional_filter,
        [&](int64_t offset) { return valid_data[offset]; });
}

// Element-nullable VECTOR_ARRAY supports element-level search only; a search
// without struct element offsets is an embedding-list search and is rejected.
TEST(ElementNullableVectorArraySearch, RejectsEmbeddingListSearch) {
    auto schema = std::make_shared<Schema>();
    auto primary_key = schema->AddDebugField("pk", DataType::INT64);
    schema->set_primary_field_id(primary_key);
    auto vector_array =
        schema->AddDebugVectorArrayField("vectors",
                                         DataType::VECTOR_FLOAT,
                                         kDim,
                                         knowhere::metric::L2,
                                         /*nullable=*/false,
                                         /*element_nullable=*/true);

    SearchInfo search_info;
    search_info.field_id_ = vector_array;
    search_info.topk_ = 1;
    search_info.round_decimal_ = -1;
    search_info.metric_type_ = knowhere::metric::L2;
    std::vector<float> query(kDim, 0.0F);

    auto opened = test::consumer::BuildVectorReader<float>(
        DataType::VECTOR_FLOAT,
        knowhere::IndexEnum::INDEX_FAISS_IDMAP,
        knowhere::metric::L2,
        kDim,
        1,
        query.data());
    const auto* reader =
        dynamic_cast<const index::IVectorReader*>(opened.reader.get());
    ASSERT_NE(reader, nullptr);
    SearchResult sealed_index_result;
    EXPECT_ANY_THROW(SearchOnSealedIndex(*schema,
                                         *reader,
                                         search_info,
                                         query.data(),
                                         nullptr,
                                         1,
                                         BitsetView{},
                                         sealed_index_result));

    SearchResult sealed_column_result;
    EXPECT_ANY_THROW(SearchOnSealedColumn(*schema,
                                          nullptr,
                                          search_info,
                                          {},
                                          query.data(),
                                          nullptr,
                                          1,
                                          0,
                                          BitsetView{},
                                          nullptr,
                                          sealed_column_result));

    auto segment = segcore::CreateGrowingSegment(schema, empty_index_meta);
    auto* growing = dynamic_cast<segcore::SegmentGrowingImpl*>(segment.get());
    ASSERT_NE(growing, nullptr);
    SearchResult growing_result;
    EXPECT_ANY_THROW(SearchOnGrowing(*growing,
                                     search_info,
                                     query.data(),
                                     nullptr,
                                     1,
                                     MAX_TIMESTAMP,
                                     BitsetView{},
                                     nullptr,
                                     growing_result));
}

}  // namespace milvus::query
