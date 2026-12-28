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

#include <cstdint>
#include <memory>
#include <optional>
#include <string>
#include <tuple>
#include <unordered_map>
#include <utility>
#include <vector>

#include "common/Chunk.h"
#include "common/ChunkWriter.h"
#include "common/GroupChunk.h"
#include "exec/operator/search-groupby/SearchGroupByOperator.h"
#include "mmap/ColumnGetter.h"
#include "mmap/ChunkedColumn.h"
#include "mmap/ChunkedColumnGroup.h"
#include "segcore/ChunkedSegmentSealedImpl.h"
#include "test_utils/cachinglayer_test_utils.h"
#include "test_utils/Constants.h"
#include "storage/Util.h"

class JsonStatsGroupByTestAccessor {
 public:
    static void
    AddColumn(milvus::index::JsonKeyStats& stats,
              const std::string& path,
              milvus::index::JSONType type,
              std::shared_ptr<milvus::ChunkStorage> column) {
        auto name = milvus::index::JsonKey(path, type).ToColumnName();
        stats.key_field_map_[path].insert(name);
        stats.shred_field_data_type_map_[name] = type;
        stats.num_rows_ = column->NumRows();
        stats.shredding_columns_[name] = std::move(column);
    }
};

namespace milvus::exec {
namespace {

struct JsonAccessStats {
    int full_views = 0;
    std::vector<int64_t> pinned_chunks;
    bool fail_pin = false;
};

template <typename Base>
class CountingJsonColumn : public Base {
 public:
    template <typename... Args>
    CountingJsonColumn(std::shared_ptr<JsonAccessStats> stats, Args&&... args)
        : Base(std::forward<Args>(args)...), stats_(std::move(stats)) {
    }

    PinWrapper<std::pair<std::vector<std::string_view>, ValidityView>>
    StringViews(
        milvus::OpContext* ctx,
        int64_t chunk_id,
        std::optional<std::pair<int64_t, int64_t>> range) const override {
        ++stats_->full_views;
        return Base::StringViews(ctx, chunk_id, range);
    }

    typename Base::TakeCellAccess
    MakeTakeCellAccess(OpContext* ctx,
                       const std::vector<int64_t>* cells) const override {
        auto access = Base::MakeTakeCellAccess(ctx, cells);
        if (cells) {
            stats_->pinned_chunks.insert(
                stats_->pinned_chunks.end(), cells->begin(), cells->end());
            return access;
        }
        using Pin = typename Base::TakeCellPin;
        return Pin([pin = std::get<Pin>(std::move(access)),
                    stats = stats_](int64_t cell) {
            if (stats->fail_pin) {
                ThrowInfo(ErrorCode::FileReadFailed,
                          "injected JSON chunk failure");
            }
            stats->pinned_chunks.push_back(cell);
            return pin(cell);
        });
    }

 private:
    std::shared_ptr<JsonAccessStats> stats_;
};

// Use real chunked columns/cache pins, without requiring binlog loading or ANN
// construction to exercise the group-by getter's random-access contract.
class JsonColumnSegment : public segcore::ChunkedSegmentSealedImpl {
 public:
    JsonColumnSegment(SchemaPtr schema,
                      FieldId field_id,
                      std::shared_ptr<ChunkStorage> column)
        : ChunkedSegmentSealedImpl(schema,
                                   empty_index_meta,
                                   segcore::SegcoreConfig::default_config(),
                                   100),
          field_id_(field_id),
          column_(std::move(column)) {
    }

    bool
    HasFieldData(FieldId field_id) const override {
        return field_id == field_id_;
    }

    std::shared_ptr<ColumnInterface>
    GetColumn(FieldId field_id) const override {
        return field_id == field_id_ && !hide_column ? column_ : nullptr;
    }

    std::pair<int64_t, int64_t>
    get_chunk_by_offset(FieldId,
                        int64_t offset,
                        OpContext* = nullptr) const override {
        return column_->GetChunkIDByOffset(offset);
    }

    bool hide_column = false;
    bool fail_json_stats_load = false;
    std::shared_ptr<index::JsonKeyStats> json_stats;
    mutable int json_stats_requests = 0;

    std::shared_ptr<index::JsonKeyStats>
    GetJsonStats(milvus::OpContext*, FieldId) const override {
        ++json_stats_requests;
        if (fail_json_stats_load) {
            ThrowInfo(ErrorCode::FileReadFailed,
                      "injected JSON stats initialization failure");
        }
        return json_stats;
    }

    int64_t
    get_row_count() const override {
        return column_->NumRows();
    }

 protected:
    PinWrapper<std::pair<std::vector<std::string_view>, ValidityView>>
    chunk_string_view_impl(
        milvus::OpContext* ctx,
        FieldId,
        int64_t chunk_id,
        std::optional<std::pair<int64_t, int64_t>> range) const override {
        return column_->StringViews(ctx, chunk_id, range);
    }

 private:
    FieldId field_id_;
    std::shared_ptr<ChunkStorage> column_;
};

class GroupByJsonGetterTest
    : public ::testing::TestWithParam<std::tuple<bool, bool>> {
 protected:
    void
    SetUp() override {
        const auto [grouped, nullable] = GetParam();
        auto schema = std::make_shared<Schema>();
        auto pk = schema->AddDebugField("pk", DataType::INT64);
        schema->set_primary_field_id(pk);
        field_id_ = schema->AddDebugField("group", DataType::JSON, nullable);
        const std::vector<int64_t> rows_per_chunk{32, 64, 4104};
        std::vector<std::unique_ptr<Chunk>> chunks;
        std::vector<std::unique_ptr<GroupChunk>> group_chunks;
        int64_t first_row = 0;
        for (auto rows : rows_per_chunk) {
            arrow::StringBuilder builder;
            for (int64_t row = first_row; row < first_row + rows; ++row) {
                if (nullable && row == 31) {
                    ASSERT_TRUE(builder.AppendNull().ok());
                    expected_.push_back(std::nullopt);
                } else {
                    ASSERT_TRUE(
                        builder.Append(documents_[row % documents_.size()])
                            .ok());
                    expected_.push_back(StringValue(row));
                }
            }
            std::shared_ptr<arrow::Array> array;
            ASSERT_TRUE(builder.Finish(&array).ok());
            const arrow::ArrayVector arrays{array};
            JSONChunkWriter writer(nullable);
            const auto [size, written_rows] = writer.calculate_size(arrays);
            ASSERT_EQ(written_rows, rows);
            auto target = std::make_shared<MemChunkTarget>(size);
            writer.write_to_target(arrays, target);
            ASSERT_EQ(target->tell(), size);
            auto* data = target->release();
            auto guard = std::make_shared<ChunkMmapGuard>(data, size, "");
            target->TransferOwnership();
            chunk_lifetimes_.push_back(guard);
            auto chunk = std::make_unique<JSONChunk>(
                rows, data, size, nullable, std::move(guard));
            if (grouped) {
                std::unordered_map<FieldId, std::shared_ptr<Chunk>> fields;
                fields.emplace(field_id_, std::move(chunk));
                group_chunks.push_back(
                    std::make_unique<GroupChunk>(std::move(fields)));
            } else {
                chunks.push_back(std::move(chunk));
            }
            first_row += rows;
        }

        const auto& field_meta = (*schema)[field_id_];
        stats_ = std::make_shared<JsonAccessStats>();
        if (grouped) {
            auto translator = std::make_unique<TestGroupChunkTranslator>(
                1,
                rows_per_chunk,
                "group_by_json_group",
                std::move(group_chunks));
            auto group =
                std::make_shared<ChunkedColumnGroup>(std::move(translator));
            column_ = std::make_shared<CountingJsonColumn<ProxyChunkColumn>>(
                stats_, std::move(group), field_id_, field_meta);
        } else {
            auto translator = std::make_unique<TestChunkTranslator>(
                rows_per_chunk, "group_by_json_column", std::move(chunks));
            auto slot =
                cachinglayer::Manager::GetInstance().CreateCacheSlot<Chunk>(
                    std::move(translator), nullptr);
            column_ = std::make_shared<
                CountingJsonColumn<ChunkedVariableColumn<Json>>>(
                stats_, std::move(slot), field_meta);
        }
        segment_ =
            std::make_unique<JsonColumnSegment>(schema, field_id_, column_);
    }

    template <typename T>
    std::shared_ptr<DataGetter<T>>
    MakeGetter(std::optional<DataType> type,
               bool strict_cast = false,
               const std::string& path = "/value",
               bool use_json_stats = true) {
        return GetDataGetter<T, Json>(nullptr,
                                      *segment_,
                                      field_id_,
                                      path,
                                      type,
                                      strict_cast,
                                      nullptr,
                                      use_json_stats);
    }

    std::optional<std::string>
    StringValue(int64_t row) const {
        switch (row % documents_.size()) {
            case 0:
                return std::string{};
            case 1:
                return std::string("a long escaped string: ") +
                       std::string("\xe4\xb8\xad\n\0tail", 9);
            default:
                return std::nullopt;
        }
    }

    std::shared_ptr<JsonAccessStats>
    InstallShreddedStrings() {
        storage::FieldDataMeta field_meta{1, 2, 36, field_id_.get(), {}};
        storage::IndexMeta index_meta{36, field_id_.get(), 6, 1};
        auto config = std::make_shared<milvus_storage::api::Properties>();
        (*config)[PROPERTY_FS_STORAGE_TYPE] = std::string("local");
        (*config)[PROPERTY_FS_ROOT_PATH] = std::string(TestLocalPath);
        storage::FileManagerContext context(
            field_meta,
            index_meta,
            storage::CreateChunkManager(config),
            storage::InitArrowFileSystem(config));
        auto json_stats = std::make_shared<index::JsonKeyStats>(context, true);
        std::vector<std::unique_ptr<Chunk>> chunks;
        const std::vector<int64_t> rows_per_chunk{64, 8, 4128};
        int64_t row = 0;
        for (auto rows : rows_per_chunk) {
            arrow::StringBuilder builder;
            for (int64_t i = 0; i < rows; ++i, ++row) {
                const auto& value = expected_[row];
                // Reproduce the existing stats writer's empty-string/null
                // representation. The getter must recover the raw empty key.
                auto status = value && !value->empty() ? builder.Append(*value)
                                                       : builder.AppendNull();
                EXPECT_TRUE(status.ok());
            }
            std::shared_ptr<arrow::Array> array;
            EXPECT_TRUE(builder.Finish(&array).ok());
            StringChunkWriter writer(true);
            const arrow::ArrayVector arrays{array};
            const auto [size, count] = writer.calculate_size(arrays);
            auto target = std::make_shared<MemChunkTarget>(size);
            writer.write_to_target(arrays, target);
            auto* data = target->release();
            auto guard = std::make_shared<ChunkMmapGuard>(data, size, "");
            target->TransferOwnership();
            chunks.push_back(std::make_unique<StringChunk>(
                count, data, size, true, std::move(guard)));
        }
        auto counts = std::make_shared<JsonAccessStats>();
        auto translator = std::make_unique<TestChunkTranslator>(
            rows_per_chunk, "group_by_shredding", std::move(chunks));
        auto slot = cachinglayer::Manager::GetInstance().CreateCacheSlot<Chunk>(
            std::move(translator), nullptr);
        FieldMeta typed_meta(FieldName("value"),
                             FieldId(600),
                             DataType::VARCHAR,
                             65535,
                             true,
                             std::nullopt);
        auto typed_column = std::make_shared<
            CountingJsonColumn<ChunkedVariableColumn<std::string>>>(
            counts, std::move(slot), typed_meta);
        JsonStatsGroupByTestAccessor::AddColumn(
            *json_stats, "/value", index::JSONType::STRING, typed_column);
        segment_->json_stats = std::move(json_stats);
        return counts;
    }

    const std::vector<std::string> documents_{
        R"({"value":""})",
        R"({"value":"a long escaped string: \u4e2d\n\u0000tail"})",
        R"({"value":42})",
        R"({"value":true})",
        R"({"value":null})",
        R"({})",
        R"({"value":[1,"x",false]})",
        R"({"value":{"k":"v"}})",
        R"({"value":-17})",
        R"({"value":false})",
        R"({"value":2.5})",
        R"({"nested":{"a/b":{"~key":"nested"}}})",
    };
    std::vector<std::weak_ptr<ChunkMmapGuard>> chunk_lifetimes_;
    std::vector<std::optional<std::string>> expected_;
    std::shared_ptr<JsonAccessStats> stats_;
    std::shared_ptr<ChunkStorage> column_;
    std::unique_ptr<JsonColumnSegment> segment_;
    FieldId field_id_{0};
};

TEST_P(GroupByJsonGetterTest, SparseReadsDoNotMaterializeWholeChunks) {
    auto getter = MakeGetter<std::string>(DataType::VARCHAR);
    for (auto offset : {96, 0, 31, 4199, 96, 1}) {
        EXPECT_EQ(getter->Get(offset), expected_[offset]);
    }
    EXPECT_EQ(stats_->full_views, 0);
    // Chunk 1 is never touched; repeated reads reuse the two existing pins.
    EXPECT_EQ(stats_->pinned_chunks, (std::vector<int64_t>{2, 0}));
}

TEST_P(GroupByJsonGetterTest, TypedValuesAndNulls) {
    auto strings = MakeGetter<std::string>(DataType::VARCHAR);
    auto integers = MakeGetter<int64_t>(DataType::INT64);
    auto booleans = MakeGetter<bool>(DataType::BOOL);
    for (int64_t row = 0; row < 12; ++row) {
        EXPECT_EQ(strings->Get(row), StringValue(row));
        EXPECT_EQ(integers->Get(row),
                  row == 2   ? std::optional<int64_t>(42)
                  : row == 8 ? std::optional<int64_t>(-17)
                             : std::nullopt);
        EXPECT_EQ(booleans->Get(row),
                  row == 3   ? std::optional<bool>(true)
                  : row == 9 ? std::optional<bool>(false)
                             : std::nullopt);
    }
    EXPECT_EQ(MakeGetter<int8_t>(DataType::INT8)->Get(8), -17);
    EXPECT_EQ(MakeGetter<int16_t>(DataType::INT16)->Get(8), -17);
    EXPECT_EQ(MakeGetter<int32_t>(DataType::INT32)->Get(8), -17);
}

TEST_P(GroupByJsonGetterTest, UntypedValuesPreserveJsonRepresentation) {
    auto getter = MakeGetter<std::string>(std::nullopt);
    EXPECT_EQ(getter->Get(0), R"("")");
    EXPECT_EQ(getter->Get(2), "42");
    EXPECT_EQ(getter->Get(3), "true");
    EXPECT_EQ(getter->Get(4), "null");
    EXPECT_EQ(getter->Get(5), std::nullopt);
    EXPECT_EQ(getter->Get(6), R"([1,"x",false])");
    EXPECT_EQ(getter->Get(7), R"({"k":"v"})");
    EXPECT_EQ(getter->Get(10), "2.5");
    EXPECT_EQ(MakeGetter<std::string>(std::nullopt, false, "")->Get(2),
              documents_[2]);
}

TEST_P(GroupByJsonGetterTest, EscapedNestedPathAndStrictCast) {
    EXPECT_EQ(
        MakeGetter<std::string>(DataType::VARCHAR, false, "/nested/a~1b/~0key")
            ->Get(11),
        "nested");
    auto strings = MakeGetter<std::string>(DataType::VARCHAR, true);
    EXPECT_EQ(strings->Get(0), "");
    for (auto row : {2, 4, 5, 6, 7}) {
        try {
            strings->Get(row);
            FAIL() << "expected strict cast failure for row " << row;
        } catch (const SegcoreError& error) {
            EXPECT_EQ(error.get_error_code(), ErrorCode::UnexpectedError);
        }
    }
    EXPECT_THROW(MakeGetter<int64_t>(DataType::INT64, true)->Get(1),
                 SegcoreError);
    EXPECT_THROW(MakeGetter<bool>(DataType::BOOL, true)->Get(2), SegcoreError);
    EXPECT_THROW(MakeGetter<std::string>(std::nullopt, true)->Get(5),
                 SegcoreError);
    if (std::get<1>(GetParam())) {
        EXPECT_EQ(strings->Get(31), std::nullopt);
        EXPECT_EQ(MakeGetter<std::string>(std::nullopt, true)->Get(31),
                  std::nullopt);
    }
}

TEST_P(GroupByJsonGetterTest, LastRowRetainsSimdjsonPadding) {
    // The last JSON in the final chunk has only the writer's tail padding.
    // Its nested string must parse successfully without copying the document.
    auto getter =
        MakeGetter<std::string>(DataType::VARCHAR, true, "/nested/a~1b/~0key");
    EXPECT_EQ(getter->Get(4199), "nested");
}

TEST_P(GroupByJsonGetterTest, ReturnedStringsOwnTheirData) {
    std::optional<std::string> saved;
    {
        auto getter = MakeGetter<std::string>(DataType::VARCHAR);
        saved = getter->Get(1);
        EXPECT_EQ(saved, expected_[1]);
        // Another parse may overwrite simdjson's decoded string buffer.
        EXPECT_EQ(MakeGetter<std::string>(
                      DataType::VARCHAR, false, "/nested/a~1b/~0key")
                      ->Get(107),
                  "nested");
        EXPECT_EQ(getter->Get(96), expected_[96]);
    }
    segment_.reset();
    column_.reset();
    EXPECT_TRUE(chunk_lifetimes_[0].expired());
    EXPECT_EQ(saved, expected_[1]);
}

TEST_P(GroupByJsonGetterTest, TransientOwnedJsonSurvivesEviction) {
    ColumnGetter<Json> getter(nullptr, *column_, GetterPinPolicy::Transient);
    auto saved = getter.GetOwn(2);
    ASSERT_TRUE(saved);
    column_->ManualEvictCache();
    EXPECT_TRUE(chunk_lifetimes_[0].expired());
    EXPECT_EQ(saved->at<int64_t>("/value").value(), 42);
}

TEST_P(GroupByJsonGetterTest, CachedPinsProtectChunksFromEviction) {
    auto getter = MakeGetter<std::string>(DataType::VARCHAR);
    EXPECT_EQ(getter->Get(37), expected_[37]);
    column_->ManualEvictCache();
    EXPECT_FALSE(chunk_lifetimes_[1].expired());
    EXPECT_EQ(getter->Get(37), expected_[37]);
    EXPECT_EQ(stats_->pinned_chunks, (std::vector<int64_t>{1}));

    getter.reset();
    column_->ManualEvictCache();
    EXPECT_TRUE(chunk_lifetimes_[1].expired());
}

TEST_P(GroupByJsonGetterTest, ChunkReadFailureKeepsItsCode) {
    auto getter = MakeGetter<std::string>(DataType::VARCHAR);
    stats_->fail_pin = true;
    try {
        getter->Get(37);
        FAIL() << "expected injected chunk read failure";
    } catch (const SegcoreError& error) {
        EXPECT_EQ(error.get_error_code(), ErrorCode::FileReadFailed);
    }
    // A failed pin must not leave an unusable entry in the getter cache.
    stats_->fail_pin = false;
    EXPECT_EQ(getter->Get(37), expected_[37]);
    EXPECT_EQ(stats_->pinned_chunks, (std::vector<int64_t>{1}));
}

TEST_P(GroupByJsonGetterTest, MissingColumnFailsGetterConstruction) {
    segment_->hide_column = true;
    try {
        MakeGetter<std::string>(DataType::VARCHAR);
        FAIL() << "expected missing JSON column failure";
    } catch (const SegcoreError& error) {
        EXPECT_EQ(error.get_error_code(), ErrorCode::UnexpectedError);
    }
    EXPECT_TRUE(stats_->pinned_chunks.empty());
    segment_->hide_column = false;
    auto getter = MakeGetter<std::string>(DataType::VARCHAR);
    EXPECT_EQ(getter->Get(37), expected_[37]);
    EXPECT_EQ(stats_->pinned_chunks, (std::vector<int64_t>{1}));
}

TEST_P(GroupByJsonGetterTest, CapturedColumnSurvivesHiddenLiveLookup) {
    auto getter = MakeGetter<std::string>(DataType::VARCHAR);
    segment_->hide_column = true;
    EXPECT_EQ(getter->Get(37), expected_[37]);
    segment_->hide_column = false;
    EXPECT_EQ(getter->Get(37), expected_[37]);
    EXPECT_EQ(stats_->pinned_chunks, (std::vector<int64_t>{1}));
}

TEST_P(GroupByJsonGetterTest, ShreddedCandidatesAvoidRawAndReusePins) {
    auto typed = InstallShreddedStrings();
    auto getter = MakeGetter<std::string>(DataType::VARCHAR);
    for (auto row : {1, 73, 61, 4093, 1}) {
        ASSERT_TRUE(expected_[row].has_value());
        EXPECT_EQ(getter->Get(row), expected_[row]);
    }
    EXPECT_TRUE(stats_->pinned_chunks.empty());
    EXPECT_EQ(typed->pinned_chunks, (std::vector<int64_t>{0, 2}));
    EXPECT_EQ(typed->full_views, 0);
    // Reader owns the column and touched pins even when stats are replaced.
    auto saved = getter->Get(1);
    segment_->json_stats.reset();
    EXPECT_EQ(getter->Get(4093), expected_[4093]);
    getter.reset();
    EXPECT_EQ(saved, expected_[1]);
}

TEST_P(GroupByJsonGetterTest, ShreddingFallbackPreservesRawSemantics) {
    auto raw = MakeGetter<std::string>(DataType::VARCHAR);
    auto typed = InstallShreddedStrings();
    auto getter = MakeGetter<std::string>(DataType::VARCHAR);
    for (auto row : {0, 2, 3, 4, 5, 6, 7, 31, 64, 72, 4199}) {
        EXPECT_EQ(getter->Get(row), raw->Get(row));
    }
    EXPECT_EQ(getter->Get(0), "");
    auto strict = MakeGetter<std::string>(DataType::VARCHAR, true);
    EXPECT_EQ(strict->Get(0), "");
    for (auto row : {2, 3, 4, 5, 6, 7}) {
        EXPECT_THROW(strict->Get(row), SegcoreError);
    }
    auto before = typed->pinned_chunks;
    auto untyped = MakeGetter<std::string>(std::nullopt);
    EXPECT_EQ(untyped->Get(0), R"("")");
    EXPECT_EQ(untyped->Get(2), "42");
    EXPECT_EQ(untyped->Get(6), R"([1,"x",false])");
    EXPECT_EQ(typed->pinned_chunks, before);
}

TEST_P(GroupByJsonGetterTest, UnsupportedPathsStayRaw) {
    InstallShreddedStrings();
    auto stats = segment_->json_stats;
    for (const auto& path : {"", "/value/0", "/0/value", "/unknown"}) {
        EXPECT_EQ(
            stats->CreateShreddingReader(path, index::JSONType::STRING, 4200),
            nullptr);
    }
    EXPECT_EQ(
        stats->CreateShreddingReader("/value", index::JSONType::ARRAY, 4200),
        nullptr);
    EXPECT_THROW(
        stats->CreateShreddingReader("/value", index::JSONType::STRING, 4199),
        SegcoreError);
    auto reader =
        stats->CreateShreddingReader("/value", index::JSONType::STRING, 4200);
    ASSERT_NE(reader, nullptr);
    EXPECT_THROW(reader->Get(-1), SegcoreError);
    EXPECT_THROW(reader->Get(4200), SegcoreError);
}

TEST_P(GroupByJsonGetterTest, UnsupportedPathsDoNotFetchJsonStats) {
    auto typed = InstallShreddedStrings();
    segment_->fail_json_stats_load = true;

    // The array's scalar elements are readable from raw JSON even when stats
    // initialization would fail. Numeric components must bypass that load.
    EXPECT_EQ(MakeGetter<int64_t>(DataType::INT64, false, "/value/0")->Get(6),
              1);
    EXPECT_EQ(
        MakeGetter<std::string>(DataType::VARCHAR, false, "/value/1")->Get(6),
        "x");
    EXPECT_EQ(MakeGetter<bool>(DataType::BOOL, false, "/value/2")->Get(6),
              false);
    for (const auto& path : {"", "/0/value", "/items/0/category"}) {
        EXPECT_EQ(
            MakeGetter<std::string>(DataType::VARCHAR, false, path)->Get(6),
            std::nullopt);
    }
    EXPECT_EQ(segment_->json_stats_requests, 0);
    EXPECT_TRUE(typed->pinned_chunks.empty());
    EXPECT_FALSE(stats_->pinned_chunks.empty());
}

TEST_P(GroupByJsonGetterTest, SupportedPathStatsLoadErrorsPropagate) {
    auto typed = InstallShreddedStrings();
    segment_->fail_json_stats_load = true;
    try {
        MakeGetter<std::string>(DataType::VARCHAR);
        FAIL() << "expected injected JSON stats initialization failure";
    } catch (const SegcoreError& error) {
        EXPECT_EQ(error.get_error_code(), ErrorCode::FileReadFailed);
    }
    EXPECT_EQ(segment_->json_stats_requests, 1);
    EXPECT_TRUE(stats_->pinned_chunks.empty());
    EXPECT_TRUE(typed->pinned_chunks.empty());

    segment_->fail_json_stats_load = false;
    auto getter = MakeGetter<std::string>(DataType::VARCHAR);
    EXPECT_EQ(getter->Get(1), expected_[1]);
    EXPECT_EQ(segment_->json_stats_requests, 2);
    EXPECT_TRUE(stats_->pinned_chunks.empty());
    EXPECT_EQ(typed->pinned_chunks, (std::vector<int64_t>{0}));
}

TEST_P(GroupByJsonGetterTest, EligiblePathWithoutTypedColumnFallsBackToRaw) {
    auto typed = InstallShreddedStrings();
    auto getter =
        MakeGetter<std::string>(DataType::VARCHAR, false, "/nested/a~1b/~0key");
    EXPECT_EQ(getter->Get(11), "nested");
    EXPECT_EQ(segment_->json_stats_requests, 1);
    EXPECT_TRUE(typed->pinned_chunks.empty());
    EXPECT_FALSE(stats_->pinned_chunks.empty());
}

TEST_P(GroupByJsonGetterTest, DisabledJsonStatsKeepRawReads) {
    auto typed = InstallShreddedStrings();
    auto getter =
        MakeGetter<std::string>(DataType::VARCHAR, false, "/value", false);
    for (auto row : {1, 73, 61, 4093}) {
        EXPECT_EQ(getter->Get(row), expected_[row]);
    }
    // The switch also prevents fetching stats, which could initialize them.
    EXPECT_EQ(segment_->json_stats_requests, 0);
    EXPECT_TRUE(typed->pinned_chunks.empty());
    EXPECT_FALSE(stats_->pinned_chunks.empty());

    MakeGetter<std::string>(DataType::VARCHAR)->Get(1);
    EXPECT_EQ(segment_->json_stats_requests, 1);
    EXPECT_EQ(typed->pinned_chunks, (std::vector<int64_t>{0}));
}

TEST_P(GroupByJsonGetterTest, ShreddingReadErrorsNeverFallBackToRaw) {
    auto typed = InstallShreddedStrings();
    auto getter = MakeGetter<std::string>(DataType::VARCHAR);
    typed->fail_pin = true;
    try {
        getter->Get(1);
        FAIL() << "expected injected typed-column I/O error";
    } catch (const SegcoreError& error) {
        EXPECT_EQ(error.get_error_code(), ErrorCode::FileReadFailed);
    }
    EXPECT_TRUE(stats_->pinned_chunks.empty());
    typed->fail_pin = false;
    EXPECT_EQ(getter->Get(1), expected_[1]);
    EXPECT_EQ(typed->pinned_chunks, (std::vector<int64_t>{0}));
}

INSTANTIATE_TEST_SUITE_P(ColumnBackends,
                         GroupByJsonGetterTest,
                         ::testing::Combine(::testing::Bool(),
                                            ::testing::Bool()));

}  // namespace
}  // namespace milvus::exec
