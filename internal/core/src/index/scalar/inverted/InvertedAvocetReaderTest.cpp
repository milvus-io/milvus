// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#include "index/test_utils/AvocetTestBackends.h"
#include <gtest/gtest.h>

#include <array>
#include <bit>
#include <filesystem>
#include <string_view>
#include <type_traits>

#include "avocet/inverted_index.h"
#include "filemanager/impl/MemoryInputStream.h"
#include "filemanager/impl/MemoryOutputStream.h"
#include "folly/hash/Checksum.h"
#include "index/test_utils/AvocetByteBuildSpecs.h"
#include "index/Meta.h"
#include "common/OpContext.h"
#include "storage/artifact/LocalDirectory.h"
#include "index/scalar/ScalarIndexUtils.h"
#include "index/scalar/inverted/InvertedIndexReader.h"

namespace milvus::index::test {
namespace {

template <typename T>
using NativeKey =
    std::conditional_t<std::is_same_v<T, std::string_view>, avocet::Utf8, T>;

template <typename T>
std::shared_ptr<InvertedIndex<T>>
MakeIndex(avocet::BuildSpec spec,
          std::span<const T> values,
          std::span<const uint64_t> offsets,
          std::vector<size_t> nulls = {},
          bool nested = false) {
    spec.document_count = offsets.size() - 1;
    avocet::InvertedIndexBuilder<NativeKey<T>> builder(
        spec,
        {{"avocet_backend",
          spec.read_policy == avocet::ReadPolicy::Pinned
              ? "resident"
              : AVOCET_TEST_BACKEND_ID}});
    builder.AddDocuments({values, offsets}, nullptr);
    auto result = std::move(builder).Finish(nullptr);
    VerifyFstReaderFixture(result, spec);
    auto engine = std::move(result).template IntoIndex<NativeKey<T>>(nullptr);
    auto storage = std::make_shared<InvertedIndexStorage<T>>(
        nullptr,
        std::move(engine),
        std::make_shared<const std::vector<size_t>>(std::move(nulls)),
        CppDataType<T>(),
        nested,
        false,
        0,
        0);
    return std::make_shared<InvertedIndex<T>>(std::move(storage));
}

template <typename T>
std::shared_ptr<InvertedIndex<T>>
MakeIndex(avocet::ReadPolicy mode,
          std::span<const T> values,
          std::span<const uint64_t> offsets,
          std::vector<size_t> nulls = {},
          bool nested = false) {
    return MakeIndex<T>(
        avocet::BuildSpec{mode, 0}, values, offsets, std::move(nulls), nested);
}

void
ExpectBits(const TargetBitmap& actual,
           size_t count,
           std::initializer_list<size_t> hits) {
    ASSERT_EQ(actual.size(), count);
    for (size_t i = 0; i < count; ++i) {
        EXPECT_EQ(actual[i],
                  std::find(hits.begin(), hits.end(), i) != hits.end())
            << "row " << i;
    }
}

class InvertedAvocetReaderTest
    : public testing::TestWithParam<avocet::ReadPolicy> {};

TEST_P(InvertedAvocetReaderTest,
       NumericPredicatesPreserveNullAndEmptyDocuments) {
    // Rows: 2, NULL, -3, 2, valid empty, 8.
    const int64_t values[] = {2, -3, 2, 8};
    const uint64_t offsets[] = {0, 1, 1, 2, 3, 3, 4};
    auto index = MakeIndex<int64_t>(GetParam(), values, offsets, {1});
    ASSERT_NE(index, nullptr);
    auto owner = index->CreateReader(nullptr);
    auto* reader = dynamic_cast<IScalarPredicateReader<int64_t>*>(owner.get());
    auto* nulls = dynamic_cast<INullReader*>(owner.get());
    ASSERT_NE(reader, nullptr);
    ASSERT_NE(nulls, nullptr);
    EXPECT_EQ(owner->Count(), 6);
    EXPECT_EQ(owner->CoordDomain(), Domain::Row);
    EXPECT_TRUE(owner->Caps().predicate);
    EXPECT_FALSE(owner->Caps().pattern_match);
    EXPECT_EQ(dynamic_cast<IPatternMatchReader*>(owner.get()), nullptr);
    index.reset();  // The request retains the engine and its storage.
    const int64_t keys[] = {2, 2, 100};
    ExpectBits(reader->In(3, keys), 6, {0, 3});
    ExpectBits(reader->NotIn(3, keys), 6, {2, 4, 5});
    ExpectBits(reader->In(0, nullptr), 6, {});
    ExpectBits(reader->NotIn(0, nullptr), 6, {0, 2, 3, 4, 5});
    ExpectBits(reader->Range(2, CompareOp::Equal), 6, {0, 3});
    ExpectBits(reader->Range(2, CompareOp::NotEqual), 6, {2, 4, 5});
    ExpectBits(reader->Range(2, CompareOp::LessThan), 6, {2});
    ExpectBits(reader->Range(2, CompareOp::LessEqual), 6, {0, 2, 3});
    ExpectBits(reader->Range(2, CompareOp::GreaterThan), 6, {5});
    ExpectBits(reader->Range(2, CompareOp::GreaterEqual), 6, {0, 3, 5});
    ExpectBits(reader->Range(-3, false, 8, false), 6, {0, 3});
    ExpectBits(reader->Range(-3, true, 8, true), 6, {0, 2, 3, 5});
    ExpectBits(reader->Range(8, true, -3, true), 6, {});
    ExpectBits(reader->Range(2, false, 2, true), 6, {});
    ExpectBits(nulls->IsNull(), 6, {1});
    auto valid = nulls->IsNotNull();
    valid.reset(0);
    ExpectBits(nulls->IsNotNull(), 6, {0, 2, 3, 4, 5});
}

TEST_P(InvertedAvocetReaderTest, NestedNullOffsetsRemainInRowDomain) {
    const int64_t values[] = {2, 9};
    const uint64_t offsets[] = {0, 1, 2};
    auto index = MakeIndex<int64_t>(GetParam(), values, offsets, {8}, true);
    ASSERT_NE(index, nullptr);
    auto owner = index->CreateReader(nullptr);
    EXPECT_EQ(owner->CoordDomain(), Domain::Element);
    EXPECT_TRUE(owner->Caps().nested);
    EXPECT_FALSE(owner->Caps().exact);
    ExpectBits(dynamic_cast<INullReader&>(*owner).IsNotNull(), 2, {0, 1});
    ExpectBits(dynamic_cast<INullReader&>(*owner).IsNull(), 2, {});
}

class InvertedAvocetByteReaderTest
    : public testing::TestWithParam<avocet::BuildSpec> {};

TEST_P(InvertedAvocetByteReaderTest, StringPredicatesUseBorrowedBytes) {
    using namespace std::literals;
    const std::string_view values[] = {"a%b", "ab", "a\nb", "猫", "", "a\0b"sv};
    const uint64_t offsets[] = {0, 1, 2, 3, 4, 5, 6, 6};
    auto index = MakeIndex<std::string_view>(GetParam(), values, offsets, {6});
    ASSERT_NE(index, nullptr);
    auto owner = index->CreateReader(nullptr);
    auto& predicates =
        dynamic_cast<IScalarPredicateReader<std::string_view>&>(*owner);
    auto& patterns = dynamic_cast<IPatternMatchReader&>(*owner);
    EXPECT_TRUE(owner->Caps().pattern_match);
    ExpectBits(predicates.In(1, values + 5), 7, {5});
    ExpectBits(predicates.Range("ab", CompareOp::Equal), 7, {1});
    ExpectBits(predicates.Range("ab", CompareOp::NotEqual), 7, {0, 2, 3, 4, 5});
    ExpectBits(predicates.Range("ab", CompareOp::GreaterThan), 7, {3});
    ExpectBits(
        predicates.Range("ab", CompareOp::LessEqual), 7, {0, 1, 2, 4, 5});
    ExpectBits(predicates.Range("a", true, "ac", false), 7, {0, 1, 2, 5});
    ExpectBits(
        patterns.PatternMatch("a", PatternOp::PrefixMatch), 7, {0, 1, 2, 5});
    ExpectBits(patterns.PatternMatch("%b", PatternOp::PostfixMatch), 7, {0});
    ExpectBits(patterns.PatternMatch("%", PatternOp::InnerMatch), 7, {0});
    ExpectBits(patterns.PatternMatch("a_b", PatternOp::Match), 7, {0, 2, 5});
    ExpectBits(patterns.PatternMatch("a\\%b", PatternOp::Match), 7, {0});
    ExpectBits(
        patterns.PatternMatch("a.b", PatternOp::RegexMatch), 7, {0, 2, 5});
    ExpectBits(patterns.PatternMatch("", PatternOp::Match), 7, {4});
    ExpectBits(patterns.PatternMatch("", PatternOp::PrefixMatch),
               7,
               {0, 1, 2, 3, 4, 5});
    EXPECT_TRUE(patterns.ShouldUseForOp(PatternOp::Match, "%"));
    EXPECT_FALSE(patterns.ShouldUseForOp(PatternOp::RegexMatch, ".*"));
}

TEST_P(InvertedAvocetReaderTest, BuildOnlySearchOptionFailsOnlyItsRequest) {
    const int64_t values[] = {2, 9};
    const uint64_t offsets[] = {0, 1, 2};
    auto index = MakeIndex<int64_t>(GetParam(), values, offsets);
    for (const auto key : {"avocet_backend", "avocet_resident_dictionary"}) {
        OpContext context;
        context.index_search_options = std::make_shared<const IndexSearchOptions>(
            IndexSearchOptions{{key, "invalid"}});
        auto reader = index->CreateReader(&context);
        try {
            (void)dynamic_cast<IScalarPredicateReader<int64_t>&>(*reader)
                .In(1, values);
            FAIL() << "accepted build-only search option";
        } catch (const SegcoreError& error) {
            EXPECT_EQ(error.get_error_code(), DataTypeInvalid);
        }
    }
    auto independent = index->CreateReader(nullptr);
    ExpectBits(dynamic_cast<IScalarPredicateReader<int64_t>&>(*independent)
                   .In(1, values),
               2,
               {0});
}

TEST_P(InvertedAvocetReaderTest, CancellationBelongsToOneRequest) {
    const int64_t values[] = {2, 9};
    const uint64_t offsets[] = {0, 1, 2};
    auto index = MakeIndex<int64_t>(GetParam(), values, offsets);
    ASSERT_NE(index, nullptr);
    folly::CancellationSource cancellation;
    OpContext context(cancellation.getToken());
    auto cancelled = index->CreateReader(&context);
    auto independent = index->CreateReader(nullptr);
    cancelled->Prefetch();
    cancellation.requestCancellation();
    EXPECT_EQ(cancelled->Count(), 2);
    try {
        dynamic_cast<IScalarPredicateReader<int64_t>&>(*cancelled)
            .In(1, values);
        FAIL() << "cancelled query returned successfully";
    } catch (const SegcoreError& error) {
        EXPECT_EQ(error.get_error_code(), FollyCancel);
    }
    ExpectBits(dynamic_cast<IScalarPredicateReader<int64_t>&>(*independent)
                   .In(1, values),
               2,
               {0});
}

template <typename T>
void
CheckBitmapBoundaries(avocet::ReadPolicy mode) {
    for (const size_t count : {0, 1, 63, 64, 65, 129}) {
        for (const bool all_null : {false, true}) {
            std::array<T, 129> keys{};
            std::vector<uint64_t> offsets{0};
            std::vector<size_t> nulls;
            size_t key_count = 0;
            for (size_t i = 0; i < count; ++i) {
                if (all_null || i % 5 == 0) {
                    nulls.push_back(i);
                } else {
                    keys[key_count++] = static_cast<T>(i % 3);
                }
                offsets.push_back(key_count);
            }
            auto index =
                MakeIndex<T>(mode,
                             std::span<const T>(keys.data(), key_count),
                             offsets,
                             nulls);
            ASSERT_NE(index, nullptr);
            auto owner = index->CreateReader(nullptr);
            auto& reader = dynamic_cast<IScalarPredicateReader<T>&>(*owner);
            const T key = static_cast<T>(1);
            const auto equal = reader.In(1, &key);
            const auto not_equal = reader.NotIn(1, &key);
            const auto valid = dynamic_cast<INullReader&>(*owner).IsNotNull();
            ASSERT_EQ(equal.size(), count);
            ASSERT_EQ(not_equal.size(), count);
            ASSERT_EQ(valid.size(), count);
            for (size_t i = 0; i < count; ++i) {
                const bool is_valid = !all_null && i % 5 != 0;
                const bool matches = static_cast<T>(i % 3) == key;
                EXPECT_EQ(equal[i], is_valid && matches) << "row " << i;
                EXPECT_EQ(not_equal[i], is_valid && !matches) << "row " << i;
                EXPECT_EQ(valid[i], is_valid) << "row " << i;
            }
        }
    }
}

TEST_P(InvertedAvocetReaderTest, EveryNumericTypePreservesBitmapBoundaries) {
    CheckBitmapBoundaries<bool>(GetParam());
    CheckBitmapBoundaries<int8_t>(GetParam());
    CheckBitmapBoundaries<int16_t>(GetParam());
    CheckBitmapBoundaries<int32_t>(GetParam());
    CheckBitmapBoundaries<int64_t>(GetParam());
    CheckBitmapBoundaries<float>(GetParam());
    CheckBitmapBoundaries<double>(GetParam());
}

TEST_P(InvertedAvocetReaderTest, ShiftedFloatBlocksKeepNullAndRangeResults) {
    constexpr size_t rows = 2053;
    std::vector<float> keys;
    std::vector<uint64_t> offsets{0};
    std::vector<size_t> nulls;
    keys.reserve(rows);
    offsets.reserve(rows + 1);
    nulls.reserve(rows / 17 + 1);
    const auto value = [](size_t row) {
        return std::bit_cast<float>(0x3f800000u +
                                    static_cast<uint32_t>(row / 2));
    };
    for (size_t row = 0; row < rows; ++row) {
        if (row % 17 == 0)
            nulls.push_back(row);
        else
            keys.push_back(value(row));
        offsets.push_back(keys.size());
    }
    avocet::InvertedIndexBuilder<float> builder(
        {GetParam(), rows},
        {{"avocet_backend",
          GetParam() == avocet::ReadPolicy::Pinned ? "resident"
                                                   : AVOCET_TEST_BACKEND_ID}});
    builder.AddDocuments({keys, offsets}, nullptr);
    auto result = std::move(builder).Finish(nullptr);
    std::array<MemoryOutputStream, 3> output;
    avocet::ComponentSink sink{output[0], output[1], output[2]};
    result.WriteComponents(sink, nullptr);
    if (GetParam() == avocet::ReadPolicy::OnDemand) {
        ASSERT_EQ(output[0].GetData()[8], 4);
        ASSERT_EQ(output[1].GetData()[10], 7);
    }
    const auto entry = [&](size_t i) {
        const auto bytes = output[i].GetData();
        return avocet::EntrySource{
            std::make_shared<MemoryInputStream>(bytes.data(), bytes.size()),
            0,
            bytes.size(),
            ~folly::crc32c(bytes.data(), bytes.size())};
    };
    auto engine = avocet::OpenInvertedIndex<float>(
        {entry(0), entry(1), entry(2)}, {}, nullptr);
    auto storage = std::make_shared<InvertedIndexStorage<float>>(
        nullptr,
        std::move(engine),
        std::make_shared<const std::vector<size_t>>(std::move(nulls)),
        DataType::FLOAT,
        false,
        false,
        0,
        0);
    auto index = std::make_shared<InvertedIndex<float>>(std::move(storage));
    auto owner = index->CreateReader(nullptr);
    auto& reader = dynamic_cast<IScalarPredicateReader<float>&>(*owner);
    const float selected[] = {value(0), value(1024), value(rows - 1)};
    const auto in = reader.In(3, selected);
    const auto not_in = reader.NotIn(3, selected);
    const auto range = reader.Range(value(511), false, value(1536), true);
    const auto is_null = dynamic_cast<INullReader&>(*owner).IsNull();
    for (size_t row = 0; row < rows; ++row) {
        const bool valid = row % 17 != 0;
        const float key = value(row);
        const bool matches =
            key == selected[0] || key == selected[1] || key == selected[2];
        EXPECT_EQ(in[row], valid && matches) << row;
        EXPECT_EQ(not_in[row], valid && !matches) << row;
        EXPECT_EQ(range[row], valid && key > value(511) && key <= value(1536))
            << row;
        EXPECT_EQ(is_null[row], !valid) << row;
    }
}

TEST(InvertedAvocetCompatibilityTest, KeepsTantivyNumericQueries) {
    for (const uint32_t version : {5u, TANTIVY_INDEX_LATEST_VERSION}) {
        auto directory = storage::LocalDirectory::CreateOwned(
            std::filesystem::temp_directory_path().string(),
            "avocet-legacy-XXXXXX",
            "legacy compatibility test");
        auto engine = std::make_shared<tantivy::TantivyIndexWrapper>(
            "values", TantivyDataType::I64, directory->Path().c_str(), version);
        const int64_t values[] = {2, -3, 2, 8};
        engine->add_array_data(values, 1, 0);
        engine->add_array_data<int64_t>(nullptr, 0, 1);
        engine->add_array_data(values + 1, 1, 2);
        engine->add_array_data(values + 2, 1, 3);
        engine->add_array_data<int64_t>(nullptr, 0, 4);
        engine->add_array_data(values + 3, 1, 5);
        engine->finish();
        engine->create_reader(SetBitsetSealed);
        auto index = std::make_shared<InvertedIndex<int64_t>>(
            directory,
            engine,
            std::make_shared<const std::vector<size_t>>(std::vector<size_t>{1}),
            DataType::INT64,
            false,
            true,
            0,
            0);
        auto owner = index->CreateReader(nullptr);
        auto& reader = dynamic_cast<IScalarPredicateReader<int64_t>&>(*owner);
        ExpectBits(reader.In(1, values), 6, {0, 3});
        ExpectBits(reader.NotIn(1, values), 6, {2, 4, 5});
        ExpectBits(reader.Range(2, CompareOp::LessEqual), 6, {0, 2, 3});
        ExpectBits(reader.Range(-3, true, 8, false), 6, {0, 2, 3});
        ExpectBits(dynamic_cast<INullReader&>(*owner).IsNull(), 6, {1});
    }
}

TEST(InvertedAvocetCompatibilityTest, KeepsTantivyStringQueries) {
    for (const uint32_t version : {5u, TANTIVY_INDEX_LATEST_VERSION}) {
        auto directory = storage::LocalDirectory::CreateOwned(
            std::filesystem::temp_directory_path().string(),
            "avocet-legacy-XXXXXX",
            "legacy compatibility test");
        auto engine = std::make_shared<tantivy::TantivyIndexWrapper>(
            "values",
            TantivyDataType::Keyword,
            directory->Path().c_str(),
            version);
        const std::string values[] = {
            "a%b", "ab", "a\nb", "猫", "", std::string("a\0b", 3)};
        engine->add_data(values, 6, 0);
        engine->add_array_data<std::string>(nullptr, 0, 6);
        engine->finish();
        engine->create_reader(SetBitsetSealed);
        auto index = std::make_shared<InvertedIndex<std::string_view>>(
            directory,
            engine,
            std::make_shared<const std::vector<size_t>>(std::vector<size_t>{6}),
            DataType::VARCHAR,
            false,
            true,
            0,
            0);
        auto owner = index->CreateReader(nullptr);
        auto& predicates =
            dynamic_cast<IScalarPredicateReader<std::string_view>&>(*owner);
        auto& patterns = dynamic_cast<IPatternMatchReader&>(*owner);
        const std::string_view key = values[5];
        ExpectBits(predicates.In(1, &key), 7, {5});
        ExpectBits(predicates.Range("a", true, "ac", false), 7, {0, 1, 2, 5});
        ExpectBits(patterns.PatternMatch("a", PatternOp::PrefixMatch),
                   7,
                   {0, 1, 2, 5});
        ExpectBits(
            patterns.PatternMatch("a_b", PatternOp::Match), 7, {0, 2, 5});
        ExpectBits(
            patterns.PatternMatch("a.b", PatternOp::RegexMatch), 7, {0, 2, 5});
    }
}

INSTANTIATE_TEST_SUITE_P(
    ReadPolicys,
    InvertedAvocetReaderTest,
    ::testing::ValuesIn(milvus::index::test::AvocetTestReadPolicies()));
INSTANTIATE_TEST_SUITE_P(Modes,
                         InvertedAvocetByteReaderTest,
                         testing::ValuesIn(AvocetByteBuildSpecs()));
}  // namespace
}  // namespace milvus::index::test
