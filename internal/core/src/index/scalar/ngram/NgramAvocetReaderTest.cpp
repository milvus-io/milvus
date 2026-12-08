// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#include "index/test_utils/AvocetTestBackends.h"
#include <gtest/gtest.h>
#include "index/test_utils/AvocetByteBuildSpecs.h"

#include <algorithm>
#include <filesystem>
#include <future>
#include "avocet/inverted_index.h"
#include "common/OpContext.h"
#include "common/RegexQuery.h"
#include "index/Utils.h"
#include "index/scalar/ngram/NgramIndexReader.h"
#include "index/scalar/ngram/NgramTokenStream.h"
#include "storage/artifact/LocalDirectory.h"
#include "tantivy-wrapper.h"

namespace milvus::index::test {
namespace {
template <class F>
void
ExpectCode(F&& action, ErrorCode code) {
    try {
        action();
        FAIL() << "expected typed error";
    } catch (const SegcoreError& error) {
        EXPECT_EQ(error.get_error_code(), code);
    }
}

TEST(NgramTokenStreamTest, PreservesUnicodeNulAndBorrowedSlices) {
    const std::string text("a\0猫😀b", 10);
    NgramTokenStream stream(text, 2, 3, nullptr);
    EXPECT_EQ(stream.CharCount(), 5);
    const std::vector<std::string_view> expected{{text.data(), 2},
                                                 {text.data(), 5},
                                                 {text.data() + 1, 4},
                                                 {text.data() + 1, 8},
                                                 {text.data() + 2, 7},
                                                 {text.data() + 2, 8},
                                                 {text.data() + 5, 5}};
    for (const auto token : expected) {
        const auto actual = stream.Next();
        ASSERT_TRUE(actual);
        EXPECT_EQ(*actual, token);
        EXPECT_EQ(actual->data(), token.data());
    }
    EXPECT_FALSE(stream.Next());
    EXPECT_FALSE(stream.Next());
}

TEST(NgramTokenStreamTest, EmptyHugeBoundsInvalidUtf8AndCancellation) {
    EXPECT_FALSE(NgramTokenStream({}, 1, SIZE_MAX, nullptr).Next());
    NgramTokenStream short_input("abc", SIZE_MAX, SIZE_MAX, nullptr);
    EXPECT_EQ(short_input.CharCount(), 3);
    EXPECT_FALSE(short_input.Next());
    for (const std::string bad : {std::string("\xff", 1),
                                  std::string("\xc0\x80", 2),
                                  std::string("\xed\xa0\x80", 3),
                                  std::string("\xf4\x90\x80\x80", 4),
                                  std::string("a\xe4\xb8", 3)}) {
        ExpectCode([&] { NgramTokenStream stream(bad, 1, 3, nullptr); },
                   UnexpectedError);
    }
    ExpectCode([] { NgramTokenStream stream("a", 0, 1, nullptr); },
               UnexpectedError);
    ExpectCode([] { NgramTokenStream stream("a", 2, 1, nullptr); },
               UnexpectedError);
    folly::CancellationSource cancellation;
    OpContext context(cancellation.getToken());
    NgramTokenStream stream("abcdef", 2, 3, &context);
    ASSERT_TRUE(stream.Next());
    cancellation.requestCancellation();
    ExpectCode([&] { stream.Next(); }, FollyCancel);
    ExpectCode([&] { NgramTokenStream empty({}, 1, 1, &context); },
               FollyCancel);
}

TEST(NgramTokenStreamTest, MatchesManualWindowsAcrossUnicodeInputs) {
    const std::string atoms[] = {"a", std::string(1, '\0'), "猫", "😀"};
    for (size_t length = 0, combinations = 1; length <= 4;
         ++length, combinations *= 4) {
        for (size_t code = 0; code < combinations; ++code) {
            std::string input;
            std::vector<size_t> offsets{0};
            auto digits = code;
            for (size_t i = 0; i < length; ++i, digits /= 4) {
                input += atoms[digits % 4];
                offsets.push_back(input.size());
            }
            for (const auto [min, max] : {std::pair<size_t, size_t>{1, 1},
                                          {1, 3},
                                          {2, 4},
                                          {3, 3},
                                          {6, 6},
                                          {1, SIZE_MAX}}) {
                NgramTokenStream stream(input, min, max, nullptr);
                EXPECT_EQ(stream.CharCount(), length);
                for (size_t begin = 0; begin < length; ++begin) {
                    for (size_t n = min; n <= std::min(max, length - begin);
                         ++n) {
                        const auto token = stream.Next();
                        ASSERT_TRUE(token);
                        EXPECT_EQ(*token,
                                  std::string_view(input).substr(
                                      offsets[begin],
                                      offsets[begin + n] - offsets[begin]));
                    }
                }
                EXPECT_FALSE(stream.Next());
            }
        }
    }
}

std::shared_ptr<NgramIndex>
MakeNative(avocet::BuildSpec spec,
           const std::vector<std::string>& values,
           size_t min,
           size_t max,
           const std::shared_ptr<const std::vector<size_t>>& nulls) {
    spec.document_count = values.size();
    avocet::InvertedIndexBuilder<avocet::Utf8> builder(
        spec,
        {{"avocet_backend",
          spec.read_policy == avocet::ReadPolicy::Pinned
              ? "resident"
              : AVOCET_TEST_BACKEND_ID}});
    std::vector<std::string_view> terms;
    for (size_t row = 0; row < values.size(); ++row) {
        terms.clear();
        if (!std::binary_search(nulls->begin(), nulls->end(), row)) {
            NgramTokenStream stream(values[row], min, max, nullptr);
            while (const auto term = stream.Next()) terms.push_back(*term);
        }
        const uint64_t offsets[] = {0, terms.size()};
        builder.AddDocuments({terms, offsets}, nullptr);
    }
    auto result = std::move(builder).Finish(nullptr);
    VerifyFstReaderFixture(result, spec);
    const auto bytes = result.MemoryUsage();
    auto storage = std::make_shared<NgramIndexStorage>(
        nullptr,
        std::move(result).IntoIndex<avocet::Utf8>(nullptr),
        nulls,
        DataType::VARCHAR,
        min,
        max,
        5000,
        false,
        bytes);
    return std::make_shared<NgramIndex>(std::move(storage));
}

std::shared_ptr<NgramIndex>
MakeTantivy(const std::vector<std::string>& values,
            size_t min,
            size_t max,
            const std::shared_ptr<const std::vector<size_t>>& nulls) {
    auto directory = storage::LocalDirectory::CreateOwned(
        std::filesystem::temp_directory_path().string(),
        "ngram-reference-XXXXXX",
        "ngram test");
    {
        tantivy::TantivyIndexWrapper writer(
            "text", directory->Path().c_str(), min, max);
        for (size_t row = 0; row < values.size(); ++row) {
            if (std::binary_search(nulls->begin(), nulls->end(), row))
                writer.add_array_data(
                    static_cast<const std::string*>(nullptr), 0, row);
            else
                writer.add_data(&values[row], 1, row);
        }
        writer.finish();
    }
    auto engine = std::make_shared<tantivy::TantivyIndexWrapper>(
        directory->Path().c_str(), true, SetBitsetSealed);
    return std::make_shared<NgramIndex>(
        directory, engine, nulls, DataType::VARCHAR, min, max, 5000, true, 0);
}

void
ExpectSame(const TargetBitmap& actual, const TargetBitmap& expected) {
    ASSERT_EQ(actual.size(), expected.size());
    for (size_t row = 0; row < actual.size(); ++row)
        EXPECT_EQ(actual[row], expected[row]) << "row " << row;
}

// Compare final predicate semantics independently of either gram engine.
bool
MatchesRaw(const std::string& value, const std::string& literal, PatternOp op) {
    switch (op) {
        case PatternOp::InnerMatch:
            return value.find(literal) != std::string::npos;
        case PatternOp::PrefixMatch:
            return value.starts_with(literal);
        case PatternOp::PostfixMatch:
            return value.ends_with(literal);
        case PatternOp::Match:
            return LikePatternMatcher(literal)(value);
        case PatternOp::RegexMatch:
            return PartialRegexMatcher(literal)(value);
    }
    return false;
}

class NgramAvocetReaderTest : public testing::TestWithParam<avocet::BuildSpec> {
};

TEST_P(NgramAvocetReaderTest, MatchesTantivyCandidatesAndPreservesPrefilter) {
    const std::vector<std::string> values{"abc",
                                          "abcX",
                                          "Xabc",
                                          "abxbc",
                                          "ABCD",
                                          "",
                                          "ignored",
                                          std::string("ab\0cd", 5),
                                          "a%bc",
                                          "猫咪😀猫咪",
                                          "café",
                                          "abcabc"};
    const auto nulls =
        std::make_shared<const std::vector<size_t>>(std::vector<size_t>{6});
    for (const auto [min, max] :
         {std::pair<size_t, size_t>{1, 1}, {2, 4}, {3, 3}}) {
        auto native = MakeNative(GetParam(), values, min, max, nulls);
        auto reader = native->CreateReader(nullptr);
        auto reference =
            MakeTantivy(values, min, max, nulls)->CreateReader(nullptr);
        native.reset();
        auto& actual = dynamic_cast<INgramReader&>(*reader);
        auto& expected = dynamic_cast<INgramReader&>(*reference);
        for (auto* query : {&actual, &expected}) {
            TargetBitmap hits(values.size(), true);
            ExpectCode(
                [&] {
                    query->Candidates(
                        std::string("ab\xff", 3), PatternOp::InnerMatch, hits);
                },
                UnexpectedError);
        }
        EXPECT_FALSE(reader->Caps().exact);
        EXPECT_TRUE(reader->Caps().ngram_candidates);
        ExpectSame(dynamic_cast<INullReader&>(*reader).IsNull(),
                   dynamic_cast<INullReader&>(*reference).IsNull());
        ExpectSame(dynamic_cast<INullReader&>(*reader).IsNotNull(),
                   dynamic_cast<INullReader&>(*reference).IsNotNull());
        for (const auto& literal :
             std::vector<std::string>{"abc",
                                      "abcabc",
                                      "ABCD",
                                      "missing",
                                      "猫咪😀",
                                      "café",
                                      "%ab%bc%",
                                      "a\\%bc",
                                      "abc|猫咪😀",
                                      "ab.*bc",
                                      std::string("ab\0c", 4),
                                      "x",
                                      "",
                                      "a|abc"}) {
            for (const auto op : {PatternOp::InnerMatch,
                                  PatternOp::PrefixMatch,
                                  PatternOp::PostfixMatch,
                                  PatternOp::Match,
                                  PatternOp::RegexMatch}) {
                EXPECT_EQ(actual.CanHandle(literal, op),
                          expected.CanHandle(literal, op));
                EXPECT_EQ(actual.CandidatesAreExact(literal, op),
                          expected.CandidatesAreExact(literal, op));
                if (!actual.CanHandle(literal, op))
                    continue;
                for (const size_t stride : {1, 2, 5}) {
                    TargetBitmap hits(values.size());
                    for (size_t row = 0; row < values.size(); row += stride)
                        hits.set(row);
                    auto baseline = hits.clone();
                    actual.Candidates(literal, op, hits);
                    expected.Candidates(literal, op, baseline);
                    ExpectSame(hits, baseline);
                    for (size_t row = 0; row < values.size(); ++row) {
                        const bool selected = row % stride == 0 && row != 6;
                        const bool exact =
                            selected && MatchesRaw(values[row], literal, op);
                        if (exact)
                            EXPECT_TRUE(hits[row]);
                        if (!selected)
                            EXPECT_FALSE(hits[row]);
                        if (actual.CandidatesAreExact(literal, op))
                            EXPECT_EQ(hits[row], exact);
                    }
                }
            }
        }
    }
}

TEST_P(NgramAvocetReaderTest, EmptyNullCancellationAndIndependentReaders) {
    const auto no_nulls = std::make_shared<const std::vector<size_t>>();
    auto empty =
        MakeNative(GetParam(), {}, 2, 4, no_nulls)->CreateReader(nullptr);
    TargetBitmap bits;
    dynamic_cast<INgramReader&>(*empty).Candidates(
        "abc", PatternOp::InnerMatch, bits);
    EXPECT_EQ(empty->Count(), 0);
    auto all_null = MakeNative(GetParam(),
                               {"ignored", ""},
                               2,
                               4,
                               std::make_shared<const std::vector<size_t>>(
                                   std::vector<size_t>{0, 1}))
                        ->CreateReader(nullptr);
    TargetBitmap null_hits(2, true);
    dynamic_cast<INgramReader&>(*all_null).Candidates(
        "abc", PatternOp::InnerMatch, null_hits);
    EXPECT_TRUE(null_hits.none());
    EXPECT_EQ(dynamic_cast<INullReader&>(*all_null).IsNull().count(), 2);
    auto index = MakeNative(GetParam(), {"abc", "abcd", ""}, 2, 4, no_nulls);
    folly::CancellationSource cancellation;
    OpContext context(cancellation.getToken());
    auto reader = index->CreateReader(&context);
    auto& query = dynamic_cast<INgramReader&>(*reader);
    TargetBitmap hits(3, true);
    query.Candidates("abc", PatternOp::InnerMatch, hits);
    EXPECT_EQ(hits.count(), 2);
    cancellation.requestCancellation();
    ExpectCode([&] { query.Candidates("abc", PatternOp::InnerMatch, hits); },
               FollyCancel);
    auto work = [index] {
        auto reader = index->CreateReader(nullptr);
        TargetBitmap hits(3, true);
        dynamic_cast<INgramReader&>(*reader).Candidates(
            "abcd", PatternOp::InnerMatch, hits);
        return hits.count() == 1 && hits[1];
    };
    auto first = std::async(std::launch::async, work);
    auto second = std::async(std::launch::async, work);
    index.reset();
    EXPECT_TRUE(first.get());
    EXPECT_TRUE(second.get());
}

INSTANTIATE_TEST_SUITE_P(Modes,
                         NgramAvocetReaderTest,
                         testing::ValuesIn(AvocetByteBuildSpecs()));
}  // namespace
}  // namespace milvus::index::test
