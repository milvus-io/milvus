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

#include <arrow/api.h>
#include <arrow/array/array_base.h>
#include <arrow/array/builder_binary.h>
#include <arrow/array/builder_primitive.h>
#include <arrow/io/memory.h>
#include <arrow/type_fwd.h>
#include <folly/FBVector.h>
#include <gtest/gtest.h>
#include <nlohmann/json.hpp>
#include <parquet/arrow/reader.h>
#include <parquet/schema.h>
#include <parquet/statistics.h>
#include <parquet/types.h>
#include <cstdint>
#include <limits>
#include <memory>
#include <optional>
#include <string>
#include <vector>

#include "common/ChunkWriter.h"
#include "common/FieldDataInterface.h"
#include "common/FieldMeta.h"
#include "common/Types.h"
#include "gtest/gtest.h"
#include "index/skipindex_stats/SkipIndexStats.h"
#include "storage/Event.h"
#include "storage/PayloadReader.h"
#include "storage/Types.h"
#include "storage/Util.h"

using namespace milvus;
using namespace milvus::index;

class SkipIndexStatsBuilderTest : public ::testing::Test {
 protected:
    void
    SetUp() override {
        auto config = milvus::Config();
        config["enable_bloom_filter"] = true;
        builder_ = std::make_unique<SkipIndexStatsBuilder>(config);
    }

    std::unique_ptr<SkipIndexStatsBuilder> builder_;
};

TEST_F(SkipIndexStatsBuilderTest, BuildFromArrowBatches) {
    // BOOL
    {
        auto schema = arrow::schema({arrow::field("col", arrow::boolean())});
        arrow::BooleanBuilder builder;
        ASSERT_TRUE(builder.Append(false).ok());
        ASSERT_TRUE(builder.Append(false).ok());
        ASSERT_TRUE(builder.Append(false).ok());
        ASSERT_TRUE(builder.Append(false).ok());

        std::shared_ptr<arrow::Array> array;
        ASSERT_TRUE(builder.Finish(&array).ok());
        auto batch = arrow::RecordBatch::Make(schema, 4, {array});
        std::vector<std::shared_ptr<arrow::RecordBatch>> batches = {batch};

        auto metrics = builder_->Build(batches, 0, arrow::Type::BOOL);
        ASSERT_NE(metrics, nullptr);
        EXPECT_EQ(metrics->GetMetricsType(), FieldChunkMetricsType::BOOLEAN);

        // Chunk is all-false. CanSkipIn takes the IN-list as a value list
        // (each entry is one queried value), so a chunk can be skipped only
        // when none of the listed values can be present.
        std::vector<Metrics> in_true = {true};  // IN(true): absent -> skip
        std::vector<Metrics> in_false = {
            false};  // IN(false): present -> no skip
        std::vector<Metrics> in_both = {true,
                                        false};  // false present -> no skip
        EXPECT_TRUE(metrics->CanSkipIn(in_true));
        EXPECT_FALSE(metrics->CanSkipIn(in_false));
        EXPECT_FALSE(metrics->CanSkipIn(in_both));
    }

    // INT8
    {
        auto schema = arrow::schema({arrow::field("col", arrow::int8())});
        arrow::Int8Builder builder;
        std::vector<int8_t> values = {-10, 0, 5, 10, 20};
        ASSERT_TRUE(builder.AppendValues(values).ok());

        std::shared_ptr<arrow::Array> array;
        ASSERT_TRUE(builder.Finish(&array).ok());
        auto batch = arrow::RecordBatch::Make(schema, values.size(), {array});
        std::vector<std::shared_ptr<arrow::RecordBatch>> batches = {batch};

        auto metrics = builder_->Build(batches, 0, arrow::Type::INT8);
        ASSERT_NE(metrics, nullptr);
        EXPECT_EQ(metrics->GetMetricsType(), FieldChunkMetricsType::INT);
        EXPECT_FALSE(metrics->CanSkipUnaryRange(OpType::Equal, int8_t(5)));
        EXPECT_TRUE(metrics->CanSkipUnaryRange(OpType::Equal, int8_t(100)));
    }

    // INT16
    {
        auto schema = arrow::schema({arrow::field("col", arrow::int16())});
        arrow::Int16Builder builder;
        for (int16_t i = 0; i < 100; ++i) {
            ASSERT_TRUE(builder.Append(i * 10).ok());
        }

        std::shared_ptr<arrow::Array> array;
        ASSERT_TRUE(builder.Finish(&array).ok());
        auto batch = arrow::RecordBatch::Make(schema, 100, {array});
        std::vector<std::shared_ptr<arrow::RecordBatch>> batches = {batch};

        auto metrics = builder_->Build(batches, 0, arrow::Type::INT16);
        ASSERT_NE(metrics, nullptr);
        EXPECT_TRUE(
            metrics->CanSkipUnaryRange(OpType::GreaterThan, int16_t(1000)));
        EXPECT_FALSE(metrics->CanSkipUnaryRange(OpType::Equal, int16_t(50)));
    }

    // INT32
    {
        auto schema = arrow::schema({arrow::field("col", arrow::int32())});
        arrow::Int32Builder builder;
        for (int32_t i = 0; i < 1000; ++i) {
            ASSERT_TRUE(builder.Append(i).ok());
        }

        std::shared_ptr<arrow::Array> array;
        ASSERT_TRUE(builder.Finish(&array).ok());
        auto batch = arrow::RecordBatch::Make(schema, 1000, {array});
        std::vector<std::shared_ptr<arrow::RecordBatch>> batches = {batch};

        auto metrics = builder_->Build(batches, 0, arrow::Type::INT32);
        ASSERT_NE(metrics, nullptr);

        std::vector<Metrics> in_values = {int32_t(2000), int32_t(3000)};
        EXPECT_TRUE(metrics->CanSkipIn(in_values));
        std::vector<Metrics> in_values2 = {int32_t(10), int32_t(20)};
        EXPECT_FALSE(metrics->CanSkipIn(in_values2));
    }

    // INT64
    {
        auto schema = arrow::schema({arrow::field("col", arrow::int64())});
        arrow::Int64Builder builder;
        std::vector<int64_t> values = {INT64_MIN / 2, 0, INT64_MAX / 2};
        ASSERT_TRUE(builder.AppendValues(values).ok());

        std::shared_ptr<arrow::Array> array;
        ASSERT_TRUE(builder.Finish(&array).ok());
        auto batch = arrow::RecordBatch::Make(schema, values.size(), {array});
        std::vector<std::shared_ptr<arrow::RecordBatch>> batches = {batch};

        auto metrics = builder_->Build(batches, 0, arrow::Type::INT64);
        ASSERT_NE(metrics, nullptr);
        EXPECT_EQ(metrics->GetMetricsType(), FieldChunkMetricsType::INT);
        EXPECT_TRUE(metrics->CanSkipUnaryRange(OpType::Equal, int64_t(114514)));
    }

    // FLOAT
    {
        auto schema = arrow::schema({arrow::field("col", arrow::float32())});
        arrow::FloatBuilder builder;
        std::vector<float> values = {-1.5f, 0.0f, 1.5f, 3.14f};
        ASSERT_TRUE(builder.AppendValues(values).ok());

        std::shared_ptr<arrow::Array> array;
        ASSERT_TRUE(builder.Finish(&array).ok());
        auto batch = arrow::RecordBatch::Make(schema, values.size(), {array});
        std::vector<std::shared_ptr<arrow::RecordBatch>> batches = {batch};

        auto metrics = builder_->Build(batches, 0, arrow::Type::FLOAT);
        ASSERT_NE(metrics, nullptr);
        EXPECT_EQ(metrics->GetMetricsType(), FieldChunkMetricsType::FLOAT);
        EXPECT_TRUE(metrics->CanSkipUnaryRange(OpType::LessThan, -2.0f));
        EXPECT_FALSE(metrics->CanSkipUnaryRange(OpType::LessThan, 0.0f));
    }

    // DOUBLE
    {
        auto schema = arrow::schema({arrow::field("col", arrow::float64())});
        arrow::DoubleBuilder builder;
        std::vector<double> values = {
            -3.141592653589793, 0.0, 2.718281828459045};
        ASSERT_TRUE(builder.AppendValues(values).ok());

        std::shared_ptr<arrow::Array> array;
        ASSERT_TRUE(builder.Finish(&array).ok());
        auto batch = arrow::RecordBatch::Make(schema, values.size(), {array});
        std::vector<std::shared_ptr<arrow::RecordBatch>> batches = {batch};

        auto metrics = builder_->Build(batches, 0, arrow::Type::DOUBLE);
        ASSERT_NE(metrics, nullptr);
        EXPECT_EQ(metrics->GetMetricsType(), FieldChunkMetricsType::FLOAT);
        EXPECT_FALSE(metrics->CanSkipUnaryRange(OpType::Equal, 0.0));
    }

    // STRING
    {
        auto schema = arrow::schema({arrow::field("col", arrow::utf8())});
        arrow::StringBuilder builder;
        std::vector<std::string> values = {"apple", "banana", "cherry", "date"};
        ASSERT_TRUE(builder.AppendValues(values).ok());

        std::shared_ptr<arrow::Array> array;
        ASSERT_TRUE(builder.Finish(&array).ok());
        auto batch = arrow::RecordBatch::Make(schema, values.size(), {array});
        std::vector<std::shared_ptr<arrow::RecordBatch>> batches = {batch};

        auto metrics = builder_->Build(batches, 0, arrow::Type::STRING);
        ASSERT_NE(metrics, nullptr);
        EXPECT_EQ(metrics->GetMetricsType(), FieldChunkMetricsType::STRING);
        EXPECT_FALSE(
            metrics->CanSkipUnaryRange(OpType::Equal, std::string("banana")));
        EXPECT_TRUE(
            metrics->CanSkipUnaryRange(OpType::Equal, std::string("zebra")));
        EXPECT_TRUE(
            metrics->CanSkipUnaryRange(OpType::LessThan, std::string("aaa")));
    }

    // STRING with N-gram
    {
        auto schema = arrow::schema({arrow::field("col", arrow::utf8())});
        arrow::StringBuilder builder;
        std::vector<std::string> values = {"milvus_vector", "database_system"};
        ASSERT_TRUE(builder.AppendValues(values).ok());

        std::shared_ptr<arrow::Array> array;
        ASSERT_TRUE(builder.Finish(&array).ok());
        auto batch = arrow::RecordBatch::Make(schema, values.size(), {array});
        std::vector<std::shared_ptr<arrow::RecordBatch>> batches = {batch};

        auto metrics = builder_->Build(batches, 0, arrow::Type::STRING);
        ASSERT_NE(metrics, nullptr);

        EXPECT_TRUE(metrics->CanSkipUnaryRange(OpType::InnerMatch,
                                               std::string("zzzzz")));
        EXPECT_FALSE(metrics->CanSkipUnaryRange(OpType::InnerMatch,
                                                std::string("vector")));
    }

    // Contains null values
    {
        auto schema = arrow::schema({arrow::field("col", arrow::int32())});
        arrow::Int32Builder builder;
        ASSERT_TRUE(builder.Append(10).ok());
        ASSERT_TRUE(builder.AppendNull().ok());
        ASSERT_TRUE(builder.Append(20).ok());
        ASSERT_TRUE(builder.AppendNull().ok());
        ASSERT_TRUE(builder.Append(30).ok());

        std::shared_ptr<arrow::Array> array;
        ASSERT_TRUE(builder.Finish(&array).ok());
        auto batch = arrow::RecordBatch::Make(schema, 5, {array});
        std::vector<std::shared_ptr<arrow::RecordBatch>> batches = {batch};

        auto metrics = builder_->Build(batches, 0, arrow::Type::INT32);
        ASSERT_NE(metrics, nullptr);

        EXPECT_FALSE(metrics->CanSkipUnaryRange(OpType::Equal, int32_t(10)));
        EXPECT_TRUE(metrics->CanSkipUnaryRange(OpType::Equal, int32_t(5)));
    }

    // Multiple Batches
    {
        auto schema = arrow::schema({arrow::field("col", arrow::int32())});
        std::vector<std::shared_ptr<arrow::RecordBatch>> batches;

        arrow::Int32Builder builder1;
        for (int i = 0; i < 100; ++i) {
            ASSERT_TRUE(builder1.Append(i).ok());
        }
        std::shared_ptr<arrow::Array> array1;
        ASSERT_TRUE(builder1.Finish(&array1).ok());
        batches.push_back(arrow::RecordBatch::Make(schema, 100, {array1}));

        arrow::Int32Builder builder2;
        for (int i = 100; i < 200; ++i) {
            ASSERT_TRUE(builder2.Append(i).ok());
        }
        std::shared_ptr<arrow::Array> array2;
        ASSERT_TRUE(builder2.Finish(&array2).ok());
        batches.push_back(arrow::RecordBatch::Make(schema, 100, {array2}));

        auto metrics = builder_->Build(batches, 0, arrow::Type::INT32);
        ASSERT_NE(metrics, nullptr);

        EXPECT_FALSE(metrics->CanSkipUnaryRange(OpType::Equal, int32_t(50)));
        EXPECT_FALSE(metrics->CanSkipUnaryRange(OpType::Equal, int32_t(150)));
        EXPECT_TRUE(metrics->CanSkipUnaryRange(OpType::Equal, int32_t(300)));
    }

    // Empty Batches
    {
        std::vector<std::shared_ptr<arrow::RecordBatch>> empty_batches;
        auto metrics = builder_->Build(empty_batches, 0, arrow::Type::INT32);

        ASSERT_NE(metrics, nullptr);
        EXPECT_EQ(metrics->GetMetricsType(), FieldChunkMetricsType::NONE);
    }
}

TEST_F(SkipIndexStatsBuilderTest, BuildFromArrowBatch_InQuery) {
    // Test INT64
    {
        auto schema = arrow::schema({arrow::field("col", arrow::int64())});
        arrow::Int64Builder builder;
        std::vector<int64_t> values = {10, 20, 30, 40, 50, 60, 70, 80, 90, 100};
        ASSERT_TRUE(builder.AppendValues(values).ok());

        std::shared_ptr<arrow::Array> array;
        ASSERT_TRUE(builder.Finish(&array).ok());
        auto batch = arrow::RecordBatch::Make(schema, values.size(), {array});
        std::vector<std::shared_ptr<arrow::RecordBatch>> batches = {batch};

        auto metrics = builder_->Build(batches, 0, arrow::Type::INT64);
        ASSERT_NE(metrics, nullptr);

        std::vector<Metrics> in_values1 = {
            int64_t(50), int64_t(150), int64_t(200)};
        ASSERT_FALSE(metrics->CanSkipIn(in_values1));

        std::vector<Metrics> in_values2 = {int64_t(5), int64_t(10)};
        ASSERT_FALSE(metrics->CanSkipIn(in_values2));

        std::vector<Metrics> in_values3 = {int64_t(100), int64_t(110)};
        ASSERT_FALSE(metrics->CanSkipIn(in_values3));

        std::vector<Metrics> in_values4 = {int64_t(2), int64_t(3), int64_t(4)};
        ASSERT_TRUE(metrics->CanSkipIn(in_values4));

        std::vector<Metrics> in_values5 = {
            int64_t(110), int64_t(120), int64_t(130)};
        ASSERT_TRUE(metrics->CanSkipIn(in_values5));

        std::vector<Metrics> in_values6 = {
            int64_t(15), int64_t(23), int64_t(55)};
        ASSERT_TRUE(metrics->CanSkipIn(in_values6));
    }

    // Test STRING
    {
        auto schema = arrow::schema({arrow::field("col", arrow::utf8())});
        arrow::StringBuilder builder;
        std::vector<std::string> values = {"apple",
                                           "banana",
                                           "cherry",
                                           "date",
                                           "elderberry",
                                           "fig",
                                           "grape",
                                           "honeydew",
                                           "kiwi",
                                           "lemon"};
        ASSERT_TRUE(builder.AppendValues(values).ok());

        std::shared_ptr<arrow::Array> array;
        ASSERT_TRUE(builder.Finish(&array).ok());
        auto batch = arrow::RecordBatch::Make(schema, values.size(), {array});
        std::vector<std::shared_ptr<arrow::RecordBatch>> batches = {batch};

        auto metrics = builder_->Build(batches, 0, arrow::Type::STRING);
        ASSERT_NE(metrics, nullptr);

        std::vector<Metrics> in_values1 = {std::string("banana"),
                                           std::string("zebra")};
        ASSERT_FALSE(metrics->CanSkipIn(in_values1));

        std::vector<Metrics> in_values2 = {std::string("aardvark"),
                                           std::string("apple")};
        ASSERT_FALSE(metrics->CanSkipIn(in_values2));

        std::vector<Metrics> in_values3 = {std::string("lemon"),
                                           std::string("mango")};
        ASSERT_FALSE(metrics->CanSkipIn(in_values3));

        std::vector<Metrics> in_values4 = {std::string("aaa"),
                                           std::string("aardvark")};
        ASSERT_TRUE(metrics->CanSkipIn(in_values4));

        std::vector<Metrics> in_values5 = {
            std::string("mango"), std::string("orange"), std::string("zebra")};
        ASSERT_TRUE(metrics->CanSkipIn(in_values5));

        std::vector<Metrics> in_values6 = {};
        ASSERT_FALSE(metrics->CanSkipIn(in_values6));
    }
}

TEST_F(SkipIndexStatsBuilderTest, StringInKeepsEmptyStringInQueryHull) {
    // The chunk range includes the empty string. Treating empty() as an
    // uninitialized sentinel collapses IN("", "zzz") to ["zzz", "zzz"]
    // and incorrectly skips this chunk.
    StringFieldChunkMetrics metrics(
        "", "banana", /*bloom_filter=*/nullptr, /*ngram_bloom_filter=*/nullptr);
    std::vector<Metrics> values = {std::string(""), std::string("zzz")};
    EXPECT_FALSE(metrics.CanSkipIn(values));
    EXPECT_FALSE(
        metrics.CanSkipIn({std::string_view(""), std::string_view("zzz")}));
}

TEST_F(SkipIndexStatsBuilderTest, BorrowedStringInValuesKeepFailOpenSemantics) {
    for (bool use_bloom : {false, true}) {
        BloomFilterPtr bloom;
        if (use_bloom) {
            bloom = NewBloomFilterWithType(
                2, DEFAULT_BLOOM_FILTER_FALSE_POSITIVE_RATE, BFType::Blocked);
            bloom->Add(std::string_view("a"));
            bloom->Add(std::string_view("b"));
        }
        StringFieldChunkMetrics metrics("a", "b", std::move(bloom), nullptr);
        EXPECT_FALSE(metrics.CanSkipIn({}));
        EXPECT_FALSE(
            metrics.CanSkipIn({std::string_view("a"), std::string_view("z")}));
        EXPECT_FALSE(metrics.CanSkipIn({std::string_view("z"), int64_t{123}}));
        EXPECT_FALSE(metrics.CanSkipIn({int64_t{123}, std::string_view("z")}));
        if (!use_bloom) {
            EXPECT_TRUE(metrics.CanSkipIn(
                {std::string_view("y"), std::string_view("z")}));
        }
    }
}

TEST(PreparedInQueryTest, StringBoundsPreserveExistingDecisions) {
    const std::vector<std::vector<Metrics>> queries = {
        {},
        {std::string("")},
        {std::string(""), std::string("zzz")},
        {std::string_view("zzz"), std::string_view("")},
        {std::string("m"), std::string_view("a"), std::string("z")},
        {std::string_view("z"), std::string_view("z")},
        {std::string_view("a"), int64_t{42}},
        {int64_t{42}, std::string_view("a")}};
    for (const auto& values : queries) {
        const PreparedInQuery query(values);
        for (const auto& range :
             std::vector<std::pair<std::string, std::string>>{
                 {"", ""}, {"", "b"}, {"a", "z"}, {"b", "c"}, {"zz", "zzz"}}) {
            StringFieldChunkMetrics metrics(
                range.first, range.second, nullptr, nullptr);
            EXPECT_EQ(metrics.CanSkipPreparedIn(query),
                      metrics.CanSkipIn(values));
        }
    }

    // Bounds must not borrow from the prepared object's owned strings: a copy
    // must remain usable even after the original is replaced.
    PreparedInQuery original({std::string(""), std::string(128, 'z')});
    const PreparedInQuery copy = original;
    original = PreparedInQuery();
    ASSERT_TRUE(copy.Bounds().has_value());
    EXPECT_EQ(std::get<std::string>(copy.Bounds()->first), "");
    EXPECT_EQ(std::get<std::string>(copy.Bounds()->second),
              std::string(128, 'z'));
    EXPECT_FALSE(StringFieldChunkMetrics("", "b", nullptr, nullptr)
                     .CanSkipPreparedIn(copy));
}

TEST(PreparedInQueryTest, NumericBoundsPreserveExistingDecisions) {
    const auto check = []<typename T>() {
        std::vector<std::vector<Metrics>> queries = {
            {},
            {T{0}},
            {T{5}, T{-5}},
            {T{20}, T{30}},
            {T{10}, T{10}},
            {std::numeric_limits<T>::lowest(), std::numeric_limits<T>::max()},
            {T{0}, std::string("invalid")},
            {std::string("invalid"), T{0}}};
        if constexpr (std::is_floating_point_v<T>) {
            const T nan = std::numeric_limits<T>::quiet_NaN();
            const T inf = std::numeric_limits<T>::infinity();
            queries.push_back({nan});
            queries.push_back({nan, T{20}});
            queries.push_back({T{20}, nan});
            queries.push_back({-inf, inf});
        }
        for (const auto& values : queries) {
            const PreparedInQuery query(values);
            if constexpr (std::is_floating_point_v<T>) {
                FloatFieldChunkMetrics<T> metrics(T{0}, T{10});
                EXPECT_EQ(metrics.CanSkipPreparedIn(query),
                          metrics.CanSkipIn(values));
            } else {
                IntFieldChunkMetrics<T> metrics(T{0}, T{10}, nullptr);
                EXPECT_EQ(metrics.CanSkipPreparedIn(query),
                          metrics.CanSkipIn(values));
            }
        }
    };
    check.template operator()<int8_t>();
    check.template operator()<int16_t>();
    check.template operator()<int32_t>();
    check.template operator()<int64_t>();
    check.template operator()<float>();
    check.template operator()<double>();

    const PreparedInQuery mixed({int8_t{1}, int64_t{100}});
    EXPECT_FALSE(mixed.Bounds().has_value());
    EXPECT_FALSE(
        IntFieldChunkMetrics<int8_t>(10, 20, nullptr).CanSkipPreparedIn(mixed));
    EXPECT_FALSE(IntFieldChunkMetrics<int8_t>(10, 20, nullptr)
                     .CanSkipPreparedIn(PreparedInQuery({int64_t{100}})));

    // A complete finite chunk can be skipped for a NaN-only query.
    // NaN is also the upper bound of a mixed list, independent of position.
    const float f_nan = std::numeric_limits<float>::quiet_NaN();
    FloatFieldChunkMetrics<float> float_metrics(0.0f, 10.0f);
    EXPECT_TRUE(PreparedInQuery({f_nan}).Bounds().has_value());
    EXPECT_TRUE(float_metrics.CanSkipIn({f_nan}));
    EXPECT_TRUE(float_metrics.CanSkipPreparedIn(PreparedInQuery({f_nan})));
    EXPECT_TRUE(float_metrics.CanSkipIn({f_nan, 20.0f}));
    EXPECT_TRUE(
        float_metrics.CanSkipPreparedIn(PreparedInQuery({f_nan, 20.0f})));
    EXPECT_TRUE(float_metrics.CanSkipIn({20.0f, f_nan}));
    EXPECT_TRUE(
        float_metrics.CanSkipPreparedIn(PreparedInQuery({20.0f, f_nan})));
    EXPECT_FALSE(float_metrics.CanSkipIn({f_nan, 5.0f}));
    EXPECT_FALSE(
        float_metrics.CanSkipPreparedIn(PreparedInQuery({f_nan, 5.0f})));
}

TEST(PreparedInQueryTest, BloomChecksKeepTheFullList) {
    auto bloom = NewBloomFilterWithType(
        16, DEFAULT_BLOOM_FILTER_FALSE_POSITIVE_RATE, BFType::Blocked);
    bloom->Add(std::string_view("middle"));
    StringFieldChunkMetrics metrics("a", "z", bloom, nullptr);
    const std::vector<Metrics> absent{std::string_view("a"),
                                      std::string_view("z")};
    const PreparedInQuery query(absent);
    ASSERT_TRUE(query.Bounds().has_value());
    // The query hull overlaps the cell, but the Bloom filter can reject every
    // queried value. Substituting only a range check would lose this pruning.
    ASSERT_TRUE(metrics.CanSkipIn(absent));
    EXPECT_FALSE(metrics.CanSkipBinaryRange(
        query.Bounds()->first, query.Bounds()->second, true, true));
    EXPECT_TRUE(metrics.CanSkipPreparedIn(query));
    EXPECT_FALSE(
        metrics.CanSkipPreparedIn(PreparedInQuery({std::string_view("a"),
                                                   std::string_view("middle"),
                                                   std::string_view("z")})));

    auto int_bloom = NewBloomFilterWithType(
        16, DEFAULT_BLOOM_FILTER_FALSE_POSITIVE_RATE, BFType::Blocked);
    const int64_t present = 5;
    int_bloom->Add(reinterpret_cast<const uint8_t*>(&present), sizeof(present));
    IntFieldChunkMetrics<int64_t> int_metrics(0, 10, int_bloom);
    const std::vector<Metrics> int_absent{int64_t{0}, int64_t{10}};
    ASSERT_TRUE(int_metrics.CanSkipIn(int_absent));
    EXPECT_TRUE(int_metrics.CanSkipPreparedIn(PreparedInQuery(int_absent)));
    EXPECT_FALSE(int_metrics.CanSkipPreparedIn(PreparedInQuery({present})));
}

TEST(PreparedInQueryTest, BooleanMetricsRetainTheFullListFallback) {
    BooleanFieldChunkMetrics metrics(false, true);
    const PreparedInQuery only_true({true});
    EXPECT_FALSE(only_true.Bounds().has_value());
    EXPECT_TRUE(metrics.CanSkipPreparedIn(only_true));
    EXPECT_FALSE(metrics.CanSkipPreparedIn(PreparedInQuery({false})));
    EXPECT_FALSE(metrics.CanSkipPreparedIn(PreparedInQuery({true, false})));
    EXPECT_FALSE(metrics.CanSkipPreparedIn(PreparedInQuery()));
    EXPECT_FALSE(
        metrics.CanSkipPreparedIn(PreparedInQuery({true, int64_t{1}})));
}

TEST(PreparedInQueryTest, RepeatedCellsUseTheSameBoundsWithoutScanningValues) {
    class CountingMetrics : public StringFieldChunkMetrics {
     public:
        CountingMetrics()
            : StringFieldChunkMetrics("a", "b", nullptr, nullptr) {
        }

        bool
        CanSkipIn(const std::vector<Metrics>& values) const override {
            ++list_calls;
            return StringFieldChunkMetrics::CanSkipIn(values);
        }

        bool
        CanSkipBinaryRange(const Metrics& lower,
                           const Metrics& upper,
                           bool lower_inclusive,
                           bool upper_inclusive) const override {
            EXPECT_EQ(&lower, expected_lower);
            EXPECT_EQ(&upper, expected_upper);
            ++range_calls;
            return StringFieldChunkMetrics::CanSkipBinaryRange(
                lower, upper, lower_inclusive, upper_inclusive);
        }

        const Metrics* expected_lower = nullptr;
        const Metrics* expected_upper = nullptr;
        mutable int list_calls = 0;
        mutable int range_calls = 0;
    };
    const std::string literal(128, 'z');
    const PreparedInQuery query(
        std::vector<Metrics>(1024, std::string_view(literal)));
    ASSERT_TRUE(query.Bounds().has_value());
    std::vector<CountingMetrics> cells(64);
    for (auto& cell : cells) {
        cell.expected_lower = &query.Bounds()->first;
        cell.expected_upper = &query.Bounds()->second;
        EXPECT_TRUE(cell.CanSkipPreparedIn(query));
        EXPECT_EQ(cell.range_calls, 1);
        EXPECT_EQ(cell.list_calls, 0);
    }
}

TEST_F(SkipIndexStatsBuilderTest, BuildFromArrowBatch_InQuery_Nullable) {
    {
        auto schema = arrow::schema({arrow::field("col", arrow::int64())});
        arrow::Int64Builder builder;

        // Data: [10, 20, NULL, NULL, 50], valid_data: 0b00010011 = 0x13
        ASSERT_TRUE(builder.Append(10).ok());
        ASSERT_TRUE(builder.Append(20).ok());
        ASSERT_TRUE(builder.AppendNull().ok());
        ASSERT_TRUE(builder.AppendNull().ok());
        ASSERT_TRUE(builder.Append(50).ok());

        std::shared_ptr<arrow::Array> array;
        ASSERT_TRUE(builder.Finish(&array).ok());
        auto batch = arrow::RecordBatch::Make(schema, 5, {array});
        std::vector<std::shared_ptr<arrow::RecordBatch>> batches = {batch};

        auto metrics = builder_->Build(batches, 0, arrow::Type::INT64);
        ASSERT_NE(metrics, nullptr);

        // Actual valid values: [10, 20, 50]
        std::vector<Metrics> in_values1 = {
            int64_t(20), int64_t(60), int64_t(70)};
        ASSERT_FALSE(metrics->CanSkipIn(in_values1));

        std::vector<Metrics> in_values2 = {int64_t(1), int64_t(2), int64_t(50)};
        ASSERT_FALSE(metrics->CanSkipIn(in_values2));

        std::vector<Metrics> in_values3 = {int64_t(1), int64_t(2), int64_t(3)};
        ASSERT_TRUE(metrics->CanSkipIn(in_values3));

        std::vector<Metrics> in_values4 = {
            int64_t(60), int64_t(70), int64_t(80)};
        ASSERT_TRUE(metrics->CanSkipIn(in_values4));

        // Should skip: NULL values (30, 40) are not in valid set
        std::vector<Metrics> in_values5 = {int64_t(30)};
        ASSERT_TRUE(metrics->CanSkipIn(in_values5));

        std::vector<Metrics> in_values6 = {};
        ASSERT_FALSE(metrics->CanSkipIn(in_values6));
    }

    // Test nullable STRING
    {
        auto schema = arrow::schema({arrow::field("col", arrow::utf8())});
        arrow::StringBuilder builder;

        // Data: ["a", "b", NULL, NULL, "e"], valid_data: 0b00010011 = 0x13
        ASSERT_TRUE(builder.Append("a").ok());
        ASSERT_TRUE(builder.Append("b").ok());
        ASSERT_TRUE(builder.AppendNull().ok());
        ASSERT_TRUE(builder.AppendNull().ok());
        ASSERT_TRUE(builder.Append("e").ok());

        std::shared_ptr<arrow::Array> array;
        ASSERT_TRUE(builder.Finish(&array).ok());
        auto batch = arrow::RecordBatch::Make(schema, 5, {array});
        std::vector<std::shared_ptr<arrow::RecordBatch>> batches = {batch};

        auto metrics = builder_->Build(batches, 0, arrow::Type::STRING);
        ASSERT_NE(metrics, nullptr);

        // Actual valid values: ["a", "b", "e"]
        std::vector<Metrics> in_values1 = {
            std::string("b"), std::string("x"), std::string("y")};
        ASSERT_FALSE(metrics->CanSkipIn(in_values1));

        std::vector<Metrics> in_values2 = {
            std::string("e"), std::string("x"), std::string("y")};
        ASSERT_FALSE(metrics->CanSkipIn(in_values2));

        std::vector<Metrics> in_values3 = {
            std::string("0"), std::string("1"), std::string("2")};
        ASSERT_TRUE(metrics->CanSkipIn(in_values3));

        std::vector<Metrics> in_values4 = {
            std::string("x"), std::string("y"), std::string("z")};
        ASSERT_TRUE(metrics->CanSkipIn(in_values4));

        // Should skip: NULL values ("c", "d") are not in valid set
        std::vector<Metrics> in_values5 = {std::string("c")};
        ASSERT_TRUE(metrics->CanSkipIn(in_values5));

        std::vector<Metrics> in_values6 = {};
        ASSERT_FALSE(metrics->CanSkipIn(in_values6));
    }
}

TEST_F(SkipIndexStatsBuilderTest, InQuery_DisableBloomFilter) {
    auto builder_no_bf = std::make_unique<SkipIndexStatsBuilder>();

    auto schema = arrow::schema({arrow::field("col", arrow::int64())});
    arrow::Int64Builder builder;

    std::vector<int64_t> values;
    for (int64_t i = 0; i < 100; ++i) {
        values.push_back(i * 10);
    }
    ASSERT_TRUE(builder.AppendValues(values).ok());

    std::shared_ptr<arrow::Array> array;
    ASSERT_TRUE(builder.Finish(&array).ok());
    auto batch = arrow::RecordBatch::Make(schema, values.size(), {array});
    std::vector<std::shared_ptr<arrow::RecordBatch>> batches = {batch};

    auto metrics = builder_no_bf->Build(batches, 0, arrow::Type::INT64);
    ASSERT_NE(metrics, nullptr);

    std::vector<Metrics> in_values1 = {int64_t(1), int64_t(2), int64_t(3)};
    ASSERT_FALSE(metrics->CanSkipIn(in_values1));

    std::vector<Metrics> in_values2 = {int64_t(15), int64_t(25)};
    ASSERT_FALSE(metrics->CanSkipIn(in_values2));

    // Values outside range should be skipped
    std::vector<Metrics> in_values3 = {int64_t(-100), int64_t(-50)};
    ASSERT_TRUE(metrics->CanSkipIn(in_values3));

    std::vector<Metrics> in_values4 = {int64_t(1000), int64_t(2000)};
    ASSERT_TRUE(metrics->CanSkipIn(in_values4));
}

TEST_F(SkipIndexStatsBuilderTest, BuildFromArrowBatch_StringNgramMatch) {
    // Multi-language test data
    auto schema = arrow::schema({arrow::field("col", arrow::utf8())});
    arrow::StringBuilder builder;
    std::vector<std::string> strings = {
        "张华考上了北京大学；李萍进了中等技术学校；我在百货公司当售货员：我们都"
        "有光明的前途",
        "張華は北京大学に入学し、李平は中等技術学校に入学し、私はデパートの販売"
        "員として働き、私たち全員に明るい未来が約束されていました。",
        "Zhang Hua a été admis à l'Université de Pékin ; Li Ping est entré "
        "dans une école secondaire technique ; j'ai travaillé comme vendeur "
        "dans un grand magasin : nous avions tous un brillant avenir.",
        "Zhang Hua was admitted to Peking University; Li Ping entered a "
        "secondary technical school; I worked as a salesperson in a department "
        "store: we all had bright futures.",
        "Zhang Hua wurde an der Peking-Universität aufgenommen, Li Ping "
        "besuchte eine technische Sekundarschule, ich arbeitete als Verkäufer "
        "in einem Kaufhaus: Wir alle hatten eine glänzende Zukunft.",
        "😀😁😂",                       // Emoji (4-byte UTF-8)
        "Ñoño",                      // Combining characters
        "👨‍👩‍👧‍👦"  // Family emoji (multiple codepoints)
    };
    ASSERT_TRUE(builder.AppendValues(strings).ok());

    std::shared_ptr<arrow::Array> array;
    ASSERT_TRUE(builder.Finish(&array).ok());
    auto batch = arrow::RecordBatch::Make(schema, strings.size(), {array});
    std::vector<std::shared_ptr<arrow::RecordBatch>> batches = {batch};

    auto metrics = builder_->Build(batches, 0, arrow::Type::STRING);
    ASSERT_NE(metrics, nullptr);
    ASSERT_EQ(metrics->GetMetricsType(), FieldChunkMetricsType::STRING);

    // PrefixMatch tests - Chinese
    ASSERT_FALSE(metrics->CanSkipUnaryRange(
        OpType::PrefixMatch, std::string("李萍进了中等技术学校")));
    ASSERT_TRUE(metrics->CanSkipUnaryRange(OpType::PrefixMatch,
                                           std::string("烽火戏诸侯")));
    ASSERT_TRUE(metrics->CanSkipUnaryRange(OpType::PrefixMatch,
                                           std::string("测试中文分词效果")));

    // PrefixMatch tests - Japanese
    ASSERT_FALSE(metrics->CanSkipUnaryRange(
        OpType::PrefixMatch, std::string("私はデパートの販売員として働き")));
    ASSERT_FALSE(metrics->CanSkipUnaryRange(
        OpType::PrefixMatch, std::string("未来が約束されていました")));
    ASSERT_FALSE(metrics->CanSkipUnaryRange(OpType::PrefixMatch,
                                            std::string("北京大学")));
    ASSERT_TRUE(metrics->CanSkipUnaryRange(
        OpType::PrefixMatch,
        std::string("日本語の単語分割の効果をテストする")));

    // PrefixMatch tests - English
    ASSERT_TRUE(metrics->CanSkipUnaryRange(
        OpType::PrefixMatch, std::string("Ingenious Film Partners")));

    // InnerMatch tests
    ASSERT_FALSE(metrics->CanSkipUnaryRange(
        OpType::InnerMatch,
        std::string("Ping besuchte eine technische Sekundarschule")));
    ASSERT_FALSE(metrics->CanSkipUnaryRange(
        OpType::InnerMatch, std::string("張華は北京大学に入学し")));
    ASSERT_FALSE(metrics->CanSkipUnaryRange(
        OpType::InnerMatch,
        std::string(" der Peking-Universität aufgenommen")));
    ASSERT_FALSE(metrics->CanSkipUnaryRange(
        OpType::InnerMatch,
        std::string("Li Ping est entré dans une école secondaire technique ")));
    ASSERT_TRUE(metrics->CanSkipUnaryRange(OpType::InnerMatch,
                                           std::string("swimming, football")));
    ASSERT_TRUE(
        metrics->CanSkipUnaryRange(OpType::InnerMatch, std::string("dog")));
    ASSERT_TRUE(
        metrics->CanSkipUnaryRange(OpType::InnerMatch, std::string("xyz")));

    // PostfixMatch tests
    ASSERT_FALSE(metrics->CanSkipUnaryRange(
        OpType::PostfixMatch,
        std::string("Li Ping entered a secondary technical school;")));
    ASSERT_FALSE(metrics->CanSkipUnaryRange(
        OpType::PostfixMatch,
        std::string("nous avions tous un brillant avenir.")));
    ASSERT_FALSE(
        metrics->CanSkipUnaryRange(OpType::PostfixMatch, std::string("j'ai ")));
    ASSERT_FALSE(metrics->CanSkipUnaryRange(OpType::PostfixMatch,
                                            std::string("j'ai travaillé")));
    ASSERT_FALSE(metrics->CanSkipUnaryRange(
        OpType::PostfixMatch, std::string("Li Ping entered a secondary")));
    ASSERT_TRUE(metrics->CanSkipUnaryRange(OpType::PostfixMatch,
                                           std::string("後藤一里")));
    ASSERT_TRUE(metrics->CanSkipUnaryRange(OpType::PostfixMatch,
                                           std::string("ルフィ")));
    ASSERT_TRUE(
        metrics->CanSkipUnaryRange(OpType::PostfixMatch, std::string("zzz")));
    ASSERT_TRUE(metrics->CanSkipUnaryRange(OpType::PostfixMatch,
                                           std::string("Guillotine")));

    // Should handle emoji correctly
    ASSERT_FALSE(
        metrics->CanSkipUnaryRange(OpType::InnerMatch, std::string("😀")));
    ASSERT_TRUE(
        metrics->CanSkipUnaryRange(OpType::InnerMatch, std::string("xyz")));
}

TEST_F(SkipIndexStatsBuilderTest,
       BuildFromArrowBatch_StringNgramMatchNullable) {
    auto schema = arrow::schema({arrow::field("col", arrow::utf8())});
    arrow::StringBuilder builder;

    // Test data: ["apple", "application", NULL, NULL, "candy"]
    // Valid data: 0b00010011 = 0x13 (bits 0, 1, 4 are valid)
    std::vector<std::string> strings = {
        "apple", "application", "abandon", "band", "candy"};
    ASSERT_TRUE(builder.Append("apple").ok());
    ASSERT_TRUE(builder.Append("application").ok());
    ASSERT_TRUE(builder.AppendNull().ok());
    ASSERT_TRUE(builder.AppendNull().ok());
    ASSERT_TRUE(builder.Append("candy").ok());

    std::shared_ptr<arrow::Array> array;
    ASSERT_TRUE(builder.Finish(&array).ok());
    auto batch = arrow::RecordBatch::Make(schema, 5, {array});
    std::vector<std::shared_ptr<arrow::RecordBatch>> batches = {batch};

    auto metrics = builder_->Build(batches, 0, arrow::Type::STRING);
    ASSERT_NE(metrics, nullptr);
    ASSERT_EQ(metrics->GetMetricsType(), FieldChunkMetricsType::STRING);

    // PrefixMatch tests
    // Actual valid values: ["apple", "application", "candy"]
    ASSERT_FALSE(
        metrics->CanSkipUnaryRange(OpType::PrefixMatch, std::string("ap")));
    ASSERT_FALSE(
        metrics->CanSkipUnaryRange(OpType::PrefixMatch, std::string("app")));
    ASSERT_FALSE(
        metrics->CanSkipUnaryRange(OpType::PrefixMatch, std::string("ba")));
    ASSERT_TRUE(
        metrics->CanSkipUnaryRange(OpType::PrefixMatch, std::string("aba")));
    ASSERT_FALSE(
        metrics->CanSkipUnaryRange(OpType::PrefixMatch, std::string("can")));
    ASSERT_TRUE(
        metrics->CanSkipUnaryRange(OpType::PrefixMatch, std::string("xyz")));
    ASSERT_TRUE(
        metrics->CanSkipUnaryRange(OpType::PrefixMatch, std::string("dog")));

    // InnerMatch tests
    ASSERT_FALSE(
        metrics->CanSkipUnaryRange(OpType::InnerMatch, std::string("ap")));
    ASSERT_FALSE(
        metrics->CanSkipUnaryRange(OpType::InnerMatch, std::string("pp")));
    ASSERT_TRUE(
        metrics->CanSkipUnaryRange(OpType::InnerMatch, std::string("ana")));
    ASSERT_FALSE(
        metrics->CanSkipUnaryRange(OpType::InnerMatch, std::string("and")));
    ASSERT_TRUE(
        metrics->CanSkipUnaryRange(OpType::InnerMatch, std::string("dog")));
    ASSERT_TRUE(
        metrics->CanSkipUnaryRange(OpType::InnerMatch, std::string("xyz")));

    // PostfixMatch tests
    ASSERT_FALSE(
        metrics->CanSkipUnaryRange(OpType::PostfixMatch, std::string("le")));
    ASSERT_FALSE(
        metrics->CanSkipUnaryRange(OpType::PostfixMatch, std::string("on")));
    ASSERT_TRUE(
        metrics->CanSkipUnaryRange(OpType::PostfixMatch, std::string("ana")));
    ASSERT_FALSE(
        metrics->CanSkipUnaryRange(OpType::PostfixMatch, std::string("dy")));
    ASSERT_TRUE(metrics->CanSkipUnaryRange(OpType::PostfixMatch,
                                           std::string("milvus")));
    ASSERT_TRUE(
        metrics->CanSkipUnaryRange(OpType::PostfixMatch, std::string("zzz")));
    ASSERT_TRUE(
        metrics->CanSkipUnaryRange(OpType::PostfixMatch, std::string("xyz")));
}

// A statistics object can exist (is_stats_set) yet report no usable min/max --
// an all-null row group, or a float row group containing NaN. Reading min()/max()
// then yields garbage bounds that would wrongly prune a matching cell. Build
// must degrade to NONE metrics (never skips) -- and never crash on a null stats.
TEST_F(SkipIndexStatsBuilderTest, BuildFromStatisticsWithoutMinMax) {
    auto make_empty_stats =
        [](parquet::Type::type physical_type,
           const std::string& name) -> std::shared_ptr<parquet::Statistics> {
        auto node = parquet::schema::PrimitiveNode::Make(
            name, parquet::Repetition::OPTIONAL, physical_type);
        // OPTIONAL leaf -> max definition level 1, max repetition level 0.
        auto descr = std::make_shared<parquet::ColumnDescriptor>(
            node, /*max_definition_level=*/1, /*max_repetition_level=*/0);
        // No Update(): the statistics object exists but HasMinMax() == false,
        // exactly as for an all-null or all-NaN row group.
        return parquet::Statistics::Make(descr.get(),
                                         arrow::default_memory_pool());
    };

    {
        auto stats = make_empty_stats(parquet::Type::DOUBLE, "d");
        ASSERT_FALSE(stats->HasMinMax());
        auto metrics = builder_->Build(DataType::DOUBLE, stats);
        ASSERT_NE(metrics, nullptr);
        EXPECT_EQ(metrics->GetMetricsType(), FieldChunkMetricsType::NONE);
        // Garbage bounds would (wrongly) skip; NONE must not prune anything.
        EXPECT_FALSE(metrics->CanSkipUnaryRange(OpType::GreaterThan, 5.0));
        EXPECT_FALSE(metrics->CanSkipUnaryRange(OpType::LessThan, -5.0));
        EXPECT_FALSE(metrics->CanSkipUnaryRange(OpType::Equal, 42.0));
    }
    {
        auto stats = make_empty_stats(parquet::Type::INT64, "i");
        ASSERT_FALSE(stats->HasMinMax());
        auto metrics = builder_->Build(DataType::INT64, stats);
        ASSERT_NE(metrics, nullptr);
        EXPECT_EQ(metrics->GetMetricsType(), FieldChunkMetricsType::NONE);
        EXPECT_FALSE(
            metrics->CanSkipUnaryRange(OpType::GreaterThan, int64_t(1000)));
        EXPECT_FALSE(metrics->CanSkipUnaryRange(OpType::Equal, int64_t(7)));
    }
    {
        auto stats = make_empty_stats(parquet::Type::BYTE_ARRAY, "s");
        ASSERT_FALSE(stats->HasMinMax());
        auto metrics = builder_->Build(DataType::VARCHAR, stats);
        ASSERT_NE(metrics, nullptr);
        EXPECT_EQ(metrics->GetMetricsType(), FieldChunkMetricsType::NONE);
        EXPECT_FALSE(
            metrics->CanSkipUnaryRange(OpType::Equal, std::string("abc")));
    }
    {
        // Defensive: a null statistics pointer must also yield NONE, not crash.
        auto metrics = builder_->Build(
            DataType::INT64, std::shared_ptr<parquet::Statistics>(nullptr));
        ASSERT_NE(metrics, nullptr);
        EXPECT_EQ(metrics->GetMetricsType(), FieldChunkMetricsType::NONE);
    }
}

TEST_F(SkipIndexStatsBuilderTest,
       BuildFromStatisticsWithWrongPhysicalTypeFallsBackToNone) {
    auto node = parquet::schema::PrimitiveNode::Make(
        "i64", parquet::Repetition::OPTIONAL, parquet::Type::INT64);
    auto descriptor = std::make_shared<parquet::ColumnDescriptor>(
        node, /*max_definition_level=*/1, /*max_repetition_level=*/0);
    auto int64_stats = parquet::MakeStatistics<parquet::Int64Type>(
        descriptor.get(), arrow::default_memory_pool());
    const int64_t values[] = {10, 20};
    int64_stats->Update(values, /*num_values=*/2, /*null_count=*/0);
    ASSERT_TRUE(int64_stats->HasMinMax());

    // INT32 expects parquet::Int32Type. A malformed/mismatched footer must not
    // be dereferenced as that type or produce a bound that can drop rows.
    auto metrics = builder_->Build(DataType::INT32, int64_stats);
    ASSERT_NE(metrics, nullptr);
    EXPECT_EQ(metrics->GetMetricsType(), FieldChunkMetricsType::NONE);
    EXPECT_FALSE(metrics->CanSkipUnaryRange(OpType::Equal, int32_t(15)));
}

TEST_F(SkipIndexStatsBuilderTest, RejectsUnorderedParquetFloatBounds) {
    const auto check = [&]<typename DType>(DataType type) {
        using T = typename DType::c_type;
        const T nan = std::numeric_limits<T>::quiet_NaN();
        const auto node = parquet::schema::PrimitiveNode::Make(
            "f", parquet::Repetition::OPTIONAL, DType::type_num);
        parquet::ColumnDescriptor descriptor(node, 1, 0);
        const auto encode = [](T value) {
            return std::string(reinterpret_cast<const char*>(&value),
                               sizeof(value));
        };
        for (const auto& [lo, hi] : std::vector<std::pair<T, T>>{
                 {nan, 7}, {3, nan}, {nan, nan}, {7, 3}}) {
            // Decode existing footer bytes. Building statistics strips NaNs.
            auto footer = parquet::Statistics::Make(&descriptor,
                                                    encode(lo),
                                                    encode(hi),
                                                    3,
                                                    0,
                                                    0,
                                                    true,
                                                    true,
                                                    false);
            ASSERT_TRUE(footer->HasMinMax());
            auto metrics = builder_->Build(type, footer);
            ASSERT_NE(metrics, nullptr);
            EXPECT_EQ(metrics->GetMetricsType(), FieldChunkMetricsType::NONE);
            EXPECT_FALSE(metrics->CanSkipUnaryRange(OpType::Equal, T{3}));
            EXPECT_FALSE(metrics->CanSkipPreparedIn(PreparedInQuery({T{3}})));
            EXPECT_FALSE(metrics->CanSkipUnaryRange(OpType::Equal, nan));
        }
    };
    check.template operator()<parquet::FloatType>(DataType::FLOAT);
    check.template operator()<parquet::DoubleType>(DataType::DOUBLE);
}

TEST_F(SkipIndexStatsBuilderTest, NaNRowsSurviveRealArrowAndParquetBounds) {
    const double nan = std::numeric_limits<double>::quiet_NaN();
    const double inf = std::numeric_limits<double>::infinity();
    const auto node = parquet::schema::PrimitiveNode::Make(
        "d", parquet::Repetition::OPTIONAL, parquet::Type::DOUBLE);
    parquet::ColumnDescriptor descriptor(node, 1, 0);
    for (const auto& values : std::vector<std::vector<double>>{
             {nan, 3.0}, {3.0, -nan}, {nan, -nan}}) {
        auto footer = parquet::MakeStatistics<parquet::DoubleType>(
            &descriptor, arrow::default_memory_pool());
        footer->Update(values.data(), values.size(), 0);
        auto from_footer = builder_->Build(DataType::DOUBLE, footer);

        arrow::DoubleBuilder builder;
        ASSERT_TRUE(builder.AppendValues(values).ok());
        std::shared_ptr<arrow::Array> array;
        ASSERT_TRUE(builder.Finish(&array).ok());
        auto batch = arrow::RecordBatch::Make(
            arrow::schema({arrow::field("d", arrow::float64())}),
            values.size(),
            {array});
        auto from_data = builder_->Build({batch}, 0, arrow::Type::DOUBLE);

        for (const auto* metrics : {from_footer.get(), from_data.get()}) {
            ASSERT_NE(metrics, nullptr);
            EXPECT_FALSE(metrics->CanSkipUnaryRange(OpType::Equal, nan));
            EXPECT_FALSE(metrics->CanSkipUnaryRange(OpType::GreaterThan, inf));
            EXPECT_FALSE(metrics->CanSkipBinaryRange(inf, nan, false, true));
            EXPECT_FALSE(metrics->CanSkipPreparedIn(PreparedInQuery({-nan})));
            if (values[0] == 3.0 || values[1] == 3.0) {
                EXPECT_FALSE(metrics->CanSkipUnaryRange(OpType::Equal, 3.0));
            }
        }
    }
}

TEST(FloatFieldChunkMetricsTest, SqlNaNOrderAndIncompleteParquetBounds) {
    const double nan = std::numeric_limits<double>::quiet_NaN();
    // Raw statistics include NaN as the maximum, so a finite > predicate
    // cannot skip a chunk that contains a NaN row.
    FloatFieldChunkMetrics<double> complete(3.0, nan);
    EXPECT_FALSE(complete.CanSkipUnaryRange(OpType::GreaterThan, 9.0));
    EXPECT_FALSE(complete.CanSkipUnaryRange(OpType::Equal, nan));
    EXPECT_FALSE(complete.CanSkipIn({nan}));
    EXPECT_TRUE(complete.CanSkipUnaryRange(OpType::LessThan, 3.0));
    // Parquet min/max may describe [NaN, 3] as [3, 3]. Preserve NaN
    // candidates, while keeping useful finite equality/range pruning.
    FloatFieldChunkMetrics<double> incomplete(3.0, 3.0, true);
    EXPECT_FALSE(incomplete.CanSkipUnaryRange(OpType::GreaterThan, 9.0));
    EXPECT_FALSE(incomplete.CanSkipUnaryRange(OpType::Equal, nan));
    EXPECT_FALSE(incomplete.CanSkipPreparedIn(PreparedInQuery({nan})));
    EXPECT_FALSE(incomplete.CanSkipBinaryRange(9.0, nan, true, true));
    EXPECT_TRUE(incomplete.CanSkipUnaryRange(OpType::Equal, 9.0));
    EXPECT_TRUE(incomplete.CanSkipBinaryRange(9.0, 10.0, true, true));
    auto cloned = incomplete.Clone();
    EXPECT_FALSE(cloned->CanSkipUnaryRange(OpType::GreaterThan, 9.0));
}

TEST(FloatFieldChunkMetricsTest, NaNInQueryBoundsNeverPruneMatchingChunk) {
    const double nan = std::numeric_limits<double>::quiet_NaN();
    const FloatFieldChunkMetrics<double> all_nan(nan, nan);
    const FloatFieldChunkMetrics<double> all_three(3.0, 3.0);
    for (const auto& values :
         std::vector<std::vector<Metrics>>{{nan, 3.0}, {3.0, nan}}) {
        const PreparedInQuery query(values);
        EXPECT_FALSE(all_nan.CanSkipPreparedIn(query));
        EXPECT_FALSE(all_three.CanSkipPreparedIn(query));
    }
}
