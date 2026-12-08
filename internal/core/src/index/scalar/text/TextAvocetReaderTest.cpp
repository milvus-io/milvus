// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#include "index/test_utils/AvocetTestBackends.h"
#include <gtest/gtest.h>
#include "index/test_utils/AvocetByteBuildSpecs.h"

#include <algorithm>
#include <future>
#include <string>
#include <vector>

#include "avocet/inverted_index.h"
#include "common/OpContext.h"
#include "index/scalar/text/TextIndexBuilder.h"
#include "index/scalar/text/TextIndexReader.h"
#include "index/test_utils/ScalarTestData.h"
#include "tokenizer.h"

namespace milvus::index::test {
namespace {

constexpr auto kStandard = R"({"tokenizer":"standard"})";

std::shared_ptr<TextIndex>
MakeNativeText(avocet::BuildSpec spec,
               const ScalarTestData<std::string_view>& data,
               const std::string& params = kStandard) {
    auto analyzer = std::make_shared<tantivy::Tokenizer>(std::string(params));
    spec.document_count = data.values.size();
    spec.with_positions = true;
    avocet::InvertedIndexBuilder<avocet::Utf8> builder(
        spec,
        {{"avocet_backend",
          spec.read_policy == avocet::ReadPolicy::Pinned
              ? "resident"
              : AVOCET_TEST_BACKEND_ID}});
    for (size_t row = 0; row < data.values.size(); ++row) {
        std::vector<std::string> words;
        std::vector<uint32_t> positions;
        if (data.validity[row]) {
            auto stream = analyzer->CreateTokenStreamCopyText(data.values[row]);
            while (stream->advance()) {
                const auto token = stream->get_token_view();
                words.emplace_back(token.token, token.token_len);
                positions.push_back(token.position);
            }
        }
        const auto terms = MakeStringViews(words);
        const uint64_t offsets[] = {0, terms.size()};
        builder.AddDocuments({terms, offsets, positions}, nullptr);
    }
    auto artifact = std::move(builder).Finish(nullptr);
    VerifyFstReaderFixture(artifact, spec);
    auto engine = std::move(artifact).IntoIndex<avocet::Utf8>(nullptr);
    auto nulls = std::make_shared<std::vector<size_t>>();
    for (size_t row = 0; row < data.values.size(); ++row) {
        if (!data.validity[row])
            nulls->push_back(row);
    }
    auto storage = std::make_shared<TextIndexStorage>(
        nullptr,
        TextIndexStorage::Native{std::move(engine), std::move(analyzer)},
        std::move(nulls),
        data.values.size(),
        DataType::VARCHAR,
        false,
        0);
    return std::make_shared<TextIndex>(std::move(storage));
}

IIndexReaderBasePtr
MakeTantivyText(const ScalarTestData<std::string_view>& data,
                const std::string& analyzer) {
    TextIndexBuilder builder(
        {.field_name = "text", .analyzer_params = analyzer});
    const ScalarTestInput<std::string_view> input(data);
    auto artifact = std::move(builder).Build(input.View());
    auto* text = dynamic_cast<TextIndexArtifact*>(artifact.get());
    auto index = std::make_shared<TextIndex>(std::move(*text).IntoStorage());
    return index->CreateReader(nullptr);
}

void
ExpectSame(const TargetBitmap& actual, const TargetBitmap& expected) {
    ASSERT_EQ(actual.size(), expected.size());
    for (size_t row = 0; row < actual.size(); ++row)
        EXPECT_EQ(actual[row], expected[row]) << "row " << row;
}

class TextAvocetReaderTest : public testing::TestWithParam<avocet::BuildSpec> {
};

TEST_P(TextAvocetReaderTest, MatchesTantivyAnalysisAndPositionSemantics) {
    ScalarTestData<std::string_view> data({"The QUICK brown fox",
                                           "quick fox",
                                           "brown quick",
                                           "",
                                           "ignored",
                                           "quick quick fox",
                                           "quick the fox",
                                           "网球和滑雪",
                                           "网球以及滑雪",
                                           "猫咪",
                                           "café",
                                           "CAFE",
                                           "quik brown",
                                           "the",
                                           "quick brown quick"});
    data.validity.reset(4);
    for (const auto analyzer : {kStandard,
                                R"({"type":"standard","stop_words":["the"]})",
                                R"({"tokenizer":"jieba"})"}) {
        SCOPED_TRACE(analyzer);
        auto native = MakeNativeText(GetParam(), data, analyzer);
        auto reader = native->CreateReader(nullptr);
        native.reset();
        auto reference = MakeTantivyText(data, analyzer);
        auto& actual = dynamic_cast<ITextMatchReader&>(*reader);
        auto& expected = dynamic_cast<ITextMatchReader&>(*reference);
        EXPECT_EQ(reader->Count(), data.values.size());
        EXPECT_EQ(reader->CoordDomain(), Domain::Row);
        EXPECT_EQ(reader->ValueType(), DataType::VARCHAR);
        EXPECT_TRUE(reader->Caps().text_match);
        ExpectSame(dynamic_cast<INullReader&>(*reader).IsNull(),
                   dynamic_cast<INullReader&>(*reference).IsNull());
        ExpectSame(dynamic_cast<INullReader&>(*reader).IsNotNull(),
                   dynamic_cast<INullReader&>(*reference).IsNotNull());
        for (const auto query : {"",
                                 "!!!",
                                 "QUICK",
                                 "quick quick",
                                 "quick fox",
                                 "quick the fox",
                                 "quick brown quick",
                                 "brown quick",
                                 "网球滑雪",
                                 "猫咪",
                                 "café",
                                 "quik",
                                 "the"}) {
            SCOPED_TRACE(query);
            for (const uint32_t minimum : {0, 1, 2, 3, 10})
                ExpectSame(actual.MatchQuery(query, minimum),
                           expected.MatchQuery(query, minimum));
            for (const uint32_t slop : {0, 1, 2, 4})
                ExpectSame(actual.PhraseMatchQuery(query, slop),
                           expected.PhraseMatchQuery(query, slop));
            for (const uint32_t distance : {0, 1, 2})
                ExpectSame(actual.FuzzyMatchQuery(query, distance),
                           expected.FuzzyMatchQuery(query, distance));
        }
        for (const uint32_t distance : {3U, 256U, UINT32_MAX}) {
            try {
                actual.FuzzyMatchQuery("quick", distance);
                FAIL() << "invalid fuzzy distance was accepted";
            } catch (const SegcoreError& error) {
                EXPECT_EQ(error.get_error_code(), InvalidParameter);
            }
        }
    }
}

TEST_P(TextAvocetReaderTest, EmptyAndAllNullPreserveRows) {
    for (const size_t rows : {0, 1, 65}) {
        ScalarTestData<std::string_view> data(
            std::vector<std::string>(rows, "x"));
        data.validity.reset();
        auto index = MakeNativeText(GetParam(), data);
        auto reader = index->CreateReader(nullptr);
        auto& query = dynamic_cast<ITextMatchReader&>(*reader);
        EXPECT_EQ(reader->Count(), rows);
        EXPECT_EQ(dynamic_cast<INullReader&>(*reader).IsNull().count(), rows);
        EXPECT_EQ(query.MatchQuery("x", 1).count(), 0);
        EXPECT_EQ(query.PhraseMatchQuery("x x", 0).count(), 0);
        EXPECT_EQ(query.FuzzyMatchQuery("x", 1).count(), 0);
    }
}

TEST_P(TextAvocetReaderTest, AnalyzerTermsKeepNulDistinctFromBackslashZero) {
    const std::string analyzer = R"({"tokenizer":"whitespace","filter":[
        {"type":"synonym","expand":false,
         "synonyms":["left => a\u0000b","right => a\\\\0b"]}]})";
    const ScalarTestData<std::string_view> data(
        {"left", "right", "left right"});
    auto native =
        MakeNativeText(GetParam(), data, analyzer)->CreateReader(nullptr);
    auto reference = MakeTantivyText(data, analyzer);
    auto& actual = dynamic_cast<ITextMatchReader&>(*native);
    auto& expected = dynamic_cast<ITextMatchReader&>(*reference);
    for (const auto term : {"left", "right"}) {
        const auto hits = expected.MatchQuery(term, 1);
        ASSERT_EQ(hits.count(), 2);
        EXPECT_EQ(hits[0], std::string_view(term) == "left");
        EXPECT_EQ(hits[1], std::string_view(term) == "right");
        EXPECT_TRUE(hits[2]);
        ExpectSame(actual.MatchQuery(term, 1), hits);
        ExpectSame(actual.FuzzyMatchQuery(term, 0), hits);
    }
}

TEST_P(TextAvocetReaderTest, RequestCancellationAndAnalyzerStateAreIsolated) {
    const ScalarTestData<std::string_view> data(
        {"QUICK fox", "brown", "quick"});
    auto index = MakeNativeText(GetParam(), data, R"({"type":"standard"})");
    folly::CancellationSource cancellation;
    OpContext context(cancellation.getToken());
    auto cancelled = index->CreateReader(&context);
    cancelled->Prefetch();
    cancellation.requestCancellation();
    try {
        dynamic_cast<ITextMatchReader&>(*cancelled).MatchQuery("quick", 1);
        FAIL() << "cancelled query returned successfully";
    } catch (const SegcoreError& error) {
        EXPECT_EQ(error.get_error_code(), FollyCancel);
    }
    std::vector<std::future<bool>> requests;
    for (size_t i = 0; i < 8; ++i) {
        requests.push_back(std::async(std::launch::async, [index] {
            auto reader = index->CreateReader(nullptr);
            auto& query = dynamic_cast<ITextMatchReader&>(*reader);
            for (size_t n = 0; n < 20; ++n) {
                const auto hits = query.MatchQuery("QUICK", 1);
                if (hits.size() != 3 || !hits[0] || hits[1] || !hits[2])
                    return false;
            }
            return true;
        }));
    }
    for (auto& request : requests) EXPECT_TRUE(request.get());
}

INSTANTIATE_TEST_SUITE_P(Modes,
                         TextAvocetReaderTest,
                         testing::ValuesIn(AvocetByteBuildSpecs()));
}  // namespace
}  // namespace milvus::index::test
