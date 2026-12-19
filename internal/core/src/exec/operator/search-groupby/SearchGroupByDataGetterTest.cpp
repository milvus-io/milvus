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
#include <sys/mman.h>

#include <cstdint>
#include <cstring>
#include <memory>
#include <optional>
#include <string>
#include <tuple>
#include <unordered_map>
#include <utility>
#include <variant>
#include <vector>

#include "common/Chunk.h"
#include "common/GroupChunk.h"
#include "exec/operator/search-groupby/SearchGroupByOperator.h"
#include "mmap/ChunkedColumn.h"
#include "mmap/ChunkedColumnGroup.h"
#include "segcore/ChunkedSegmentSealedImpl.h"
#include "test_utils/cachinglayer_test_utils.h"

namespace milvus::exec {
namespace {

struct StringAccessStats {
    int full_views = 0;
    std::vector<std::vector<int64_t>> requests;
    std::vector<int64_t> pinned_chunks;
    bool fail_pin = false;
};

template <typename Base>
class CountingStringColumn : public Base {
 public:
    template <typename... Args>
    CountingStringColumn(std::shared_ptr<StringAccessStats> stats,
                         Args&&... args)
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

    TakeResultPtr
    Take(OpContext* ctx, TakeOptions options) const override {
        auto& request = stats_->requests.emplace_back();
        for (int64_t i = 0; i < options.offsets.size; ++i) {
            request.push_back(options.offsets[i]);
        }
        return Base::Take(ctx, std::move(options));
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
                          "injected string chunk failure");
            }
            stats->pinned_chunks.push_back(cell);
            return pin(cell);
        });
    }

 private:
    std::shared_ptr<StringAccessStats> stats_;
};

// Use real chunked columns/cache pins, without requiring binlog loading or ANN
// construction to exercise the group-by reader's batch access.
class StringColumnSegment : public segcore::ChunkedSegmentSealedImpl {
 public:
    StringColumnSegment(SchemaPtr schema,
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
        return field_id == field_id_ ? column_ : nullptr;
    }

    std::pair<int64_t, int64_t>
    get_chunk_by_offset(FieldId,
                        int64_t offset,
                        OpContext* = nullptr) const override {
        return column_->GetChunkIDByOffset(offset);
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

class GroupByStringGetterTest
    : public ::testing::TestWithParam<std::tuple<bool, bool>> {
 protected:
    void
    SetUp() override {
        const auto [grouped, nullable] = GetParam();
        auto schema = std::make_shared<Schema>();
        auto pk = schema->AddDebugField("pk", DataType::INT64);
        schema->set_primary_field_id(pk);
        field_id_ = schema->AddDebugField("group", DataType::VARCHAR, nullable);
        const std::vector<int64_t> rows_per_chunk{32, 64, 96};
        std::vector<std::unique_ptr<Chunk>> chunks;
        std::vector<std::unique_ptr<GroupChunk>> group_chunks;
        int64_t first_row = 0;
        for (auto rows : rows_per_chunk) {
            const auto bitmap_bytes = nullable ? (rows + 7) / 8 : 0;
            const auto header_bytes =
                bitmap_bytes + (rows + 1) * sizeof(uint32_t);
            std::vector<std::string> values;
            size_t payload_bytes = 0;
            for (int64_t row = first_row; row < first_row + rows; ++row) {
                auto value = row == 0
                                 ? std::string{}
                                 : std::string(80, 'a') + std::to_string(row);
                if (row == 96) {
                    value = std::string("with\0nul", 8);
                }
                payload_bytes += value.size();
                values.push_back(value);
                expected_.push_back(nullable && row == 31
                                        ? std::nullopt
                                        : std::optional<std::string>(value));
            }
            std::vector<char> buffer(
                header_bytes + payload_bytes + MMAP_STRING_PADDING, 0);
            uint32_t offset = header_bytes;
            for (int64_t i = 0; i <= rows; ++i) {
                std::memcpy(buffer.data() + bitmap_bytes + i * sizeof(offset),
                            &offset,
                            sizeof(offset));
                if (i == rows) {
                    break;
                }
                if (nullable && expected_[first_row + i].has_value()) {
                    buffer[i / 8] |= 1 << (i % 8);
                }
                std::memcpy(
                    buffer.data() + offset, values[i].data(), values[i].size());
                offset += values[i].size();
            }
            auto* data = static_cast<char*>(mmap(nullptr,
                                                 buffer.size(),
                                                 PROT_READ | PROT_WRITE,
                                                 MAP_PRIVATE | MAP_ANONYMOUS,
                                                 -1,
                                                 0));
            ASSERT_NE(data, MAP_FAILED);
            auto guard =
                std::make_shared<ChunkMmapGuard>(data, buffer.size(), "");
            std::memcpy(data, buffer.data(), buffer.size());
            chunk_lifetimes_.push_back(guard);
            auto chunk = std::make_unique<StringChunk>(
                rows, data, buffer.size(), nullable, std::move(guard));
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
        stats_ = std::make_shared<StringAccessStats>();
        if (grouped) {
            auto translator = std::make_unique<TestGroupChunkTranslator>(
                1,
                rows_per_chunk,
                "group_by_string_group",
                std::move(group_chunks));
            auto group =
                std::make_shared<ChunkedColumnGroup>(std::move(translator));
            column_ = std::make_shared<CountingStringColumn<ProxyChunkColumn>>(
                stats_, std::move(group), field_id_, field_meta);
        } else {
            auto translator = std::make_unique<TestChunkTranslator>(
                rows_per_chunk, "group_by_string_column", std::move(chunks));
            auto slot =
                cachinglayer::Manager::GetInstance().CreateCacheSlot<Chunk>(
                    std::move(translator), nullptr);
            column_ = std::make_shared<
                CountingStringColumn<ChunkedVariableColumn<std::string>>>(
                stats_, std::move(slot), field_meta);
        }
        segment_ =
            std::make_unique<StringColumnSegment>(schema, field_id_, column_);
    }

    std::vector<std::weak_ptr<ChunkMmapGuard>> chunk_lifetimes_;
    std::vector<std::optional<std::string>> expected_;
    std::shared_ptr<StringAccessStats> stats_;
    std::shared_ptr<ChunkStorage> column_;
    std::unique_ptr<StringColumnSegment> segment_;
    FieldId field_id_{0};
};

TEST_P(GroupByStringGetterTest, SparseReadsDoNotMaterializeWholeChunks) {
    const GroupByFieldReader<std::string> reader(nullptr, *segment_, field_id_);
    const std::vector<int64_t> rows{96, 0, 31, 191, 96, 0};
    const auto keys = reader.Read(rows);
    ASSERT_EQ(keys.size(), rows.size());
    for (size_t i = 0; i < rows.size(); ++i) {
        EXPECT_EQ(keys[i], expected_[rows[i]]);
    }
    EXPECT_EQ(stats_->full_views, 0);
    ASSERT_EQ(stats_->requests.size(), 1);
    EXPECT_EQ(stats_->requests.front(), rows);
    EXPECT_EQ(stats_->pinned_chunks, (std::vector<int64_t>{2, 0, 2, 0}));
}

TEST_P(GroupByStringGetterTest, ReturnedStringsOwnTheirData) {
    const GroupByFieldReader<std::string> reader(nullptr, *segment_, field_id_);
    const auto keys = reader.Read({32, 96, 32});
    ASSERT_EQ(keys.size(), 3);
    column_->ManualEvictCache();
    EXPECT_TRUE(chunk_lifetimes_[1].expired());
    EXPECT_TRUE(chunk_lifetimes_[2].expired());
    EXPECT_EQ(keys[0], expected_[32]);
    EXPECT_EQ(keys[1], expected_[96]);
    EXPECT_EQ(keys[2], expected_[32]);
}

TEST_P(GroupByStringGetterTest, ChunkReadFailureKeepsItsCode) {
    const GroupByFieldReader<std::string> reader(nullptr, *segment_, field_id_);
    stats_->fail_pin = true;
    try {
        reader.Read({32});
        FAIL() << "expected injected chunk read failure";
    } catch (const SegcoreError& error) {
        EXPECT_EQ(error.get_error_code(), ErrorCode::FileReadFailed);
    }
    stats_->fail_pin = false;
    EXPECT_EQ(reader.Read({32}).front(), expected_[32]);
}

TEST_P(GroupByStringGetterTest, GroupByTakesOnlyConsumedCandidatesInOrder) {
    class Candidates final : public VectorIterator {
     public:
        bool
        HasNext() override {
            return next < rows.size();
        }
        std::optional<std::pair<int64_t, float>>
        Next() override {
            const auto row = rows.at(next++);
            return std::make_pair(row, static_cast<float>(next));
        }
        // The last row is invalid and must never be consumed after TopK.
        std::vector<int64_t> rows{96, 96, 0, 31, -1};
        size_t next = 0;
    };
    auto it = std::make_shared<Candidates>();
    SearchInfo info;
    info.topk_ = 3;
    info.group_size_ = 1;
    info.metric_type_ = knowhere::metric::L2;
    info.group_by_field_ids_ = {field_id_};
    std::vector<CompositeGroupKey> keys;
    std::vector<int64_t> offsets;
    std::vector<float> distances;
    std::vector<size_t> prefix;
    SearchGroupBy(
        nullptr, {it}, info, keys, *segment_, offsets, distances, prefix);
    EXPECT_EQ(it->next, 4);
    EXPECT_EQ(stats_->requests,
              (std::vector<std::vector<int64_t>>{{96, 96, 0}, {31}}));
    EXPECT_EQ(offsets, (std::vector<int64_t>{96, 0, 31}));
    EXPECT_EQ(distances, (std::vector<float>{1, 3, 4}));
    EXPECT_EQ(prefix, (std::vector<size_t>{0, 3}));

    // A large TopK must still issue bounded Takes with the exact input order.
    it->next = 0;
    it->rows.clear();
    for (int64_t row = 159; row >= 0; --row) {
        it->rows.push_back(row);
    }
    info.topk_ = it->rows.size();
    stats_->requests.clear();
    keys.clear();
    offsets.clear();
    distances.clear();
    prefix.clear();
    SearchGroupBy(
        nullptr, {it}, info, keys, *segment_, offsets, distances, prefix);
    EXPECT_EQ(offsets, it->rows);
    size_t seen = 0;
    for (const auto& request : stats_->requests) {
        EXPECT_LE(request.size(), kGroupByBatchSize);
        ASSERT_LE(seen + request.size(), it->rows.size());
        EXPECT_TRUE(std::equal(
            request.begin(), request.end(), it->rows.begin() + seen));
        seen += request.size();
    }
    EXPECT_EQ(seen, it->rows.size());
    column_->ManualEvictCache();
    EXPECT_TRUE(chunk_lifetimes_[0].expired());
    EXPECT_TRUE(chunk_lifetimes_[2].expired());
    ASSERT_EQ(keys.size(), offsets.size());
    for (size_t i = 0; i < keys.size(); ++i) {
        ASSERT_EQ(keys[i].Size(), 1);
        EXPECT_EQ(keys[i][0], GroupByValueType(expected_[offsets[i]]));
    }
}

INSTANTIATE_TEST_SUITE_P(ColumnBackends,
                         GroupByStringGetterTest,
                         ::testing::Combine(::testing::Bool(),
                                            ::testing::Bool()));

}  // namespace
}  // namespace milvus::exec
