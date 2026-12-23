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

#include <iterator>
#include <random>
#include <string>
#include <vector>

#include "common/EasyAssert.h"
#include "index/scalar/text/TextBooleanMatchTestUtil.h"
#include "tantivy-wrapper.h"

namespace milvus::index {
namespace {

using namespace boolean_text_test;

Rows
SmallRows() {
    Rows rows;
    for (const auto* text : {"a b", "a c", "b c", "c", "a b c"}) {
        rows.Add(text);
    }
    rows.AddNull();
    rows.Add("and or");
    return rows;
}

struct QueryCase {
    const char* query;
    std::vector<size_t> hits;
};

// Row 5 is NULL and must never match, including under NOT.
const std::vector<QueryCase>&
BasicCases() {
    static const std::vector<QueryCase> cases{{"a AND b", {0, 4}},
                                              {"a AND b OR c", {0, 1, 2, 3, 4}},
                                              {"a AND (b OR c)", {0, 1, 4}},
                                              {"NOT a", {2, 3, 6}},
                                              {"NOT a AND c", {2, 3}},
                                              {"NOT (a OR b)", {3, 6}},
                                              {"NOT NOT a", {0, 1, 4}},
                                              {"and", {6}},
                                              {"missing OR a", {0, 1, 4}},
                                              {"missing AND a", {}}};
    return cases;
}

std::vector<size_t>
Offsets(const TargetBitmap& bitmap) {
    std::vector<size_t> out;
    for (size_t i = 0; i < bitmap.size(); ++i) {
        if (bitmap[i]) {
            out.push_back(i);
        }
    }
    return out;
}

TEST(TextBooleanMatch, NaiveBasic) {
    const auto text = BuildSealed(SmallRows());
    for (const auto& c : BasicCases()) {
        SCOPED_TRACE(c.query);
        const auto hits = text.reader->BooleanMatchQueryNaive(c.query);
        EXPECT_EQ(hits.size(), 7);
        EXPECT_EQ(Offsets(hits), c.hits);
    }
}

TEST(TextBooleanMatch, ParseErrors) {
    const auto text = BuildSealed(SmallRows());
    const std::vector<std::string> bad{"",
                                       "   ",
                                       "a b",
                                       "a AND",
                                       "OR a",
                                       "NOT",
                                       "(a",
                                       "a)",
                                       "()",
                                       "\"a\"",
                                       std::string(100000, '(') + "a"};
    for (const auto& query : bad) {
        SCOPED_TRACE(query.substr(0, 20));
        try {
            text.reader->BooleanMatchQueryNaive(query);
            ADD_FAILURE() << "accepted";
        } catch (const SegcoreError& e) {
            EXPECT_EQ(e.get_error_code(), ErrorCode::InvalidParameter)
                << e.what();
        }
    }
}

constexpr double kRatios[] = {0.0, 1.0 / 128, 1.0};

template <typename Fn>
void
ForEachStrategy(Fn&& fn) {
    for (const double ratio : kRatios) {
        for (const bool reuse : {false, true}) {
            SCOPED_TRACE(::testing::Message()
                         << "ratio=" << ratio << " reuse=" << reuse);
            fn(ratio, reuse);
        }
    }
}

// Both the TRUE rows and the NULL rows must equal today's plan.
void
ExpectSameAsMultiLeaf(const TextIndexReader& reader, const Node& node) {
    const auto query = ToQuery(node);
    SCOPED_TRACE(query);
    const auto expected = EvalMultiLeaf(reader, node);
    ASSERT_NE(expected, nullptr);
    const auto valid = reader.IsNotNull();
    const auto rows = static_cast<size_t>(reader.Count());
    ForEachStrategy([&](double ratio, bool reuse) {
        const auto hits = reader.BooleanMatchQuery(query, ratio, reuse);
        ASSERT_EQ(hits.size(), rows);
        const TargetBitmapView data(expected->GetRawData(), rows);
        const TargetBitmapView expected_valid(expected->GetValidRawData(),
                                              rows);
        for (size_t i = 0; i < rows; ++i) {
            ASSERT_EQ(valid[i], expected_valid[i]) << "validity of row " << i;
            ASSERT_EQ(hits[i], data[i] && expected_valid[i]) << "row " << i;
        }
    });
}

// Word i appears in roughly density(i) of the rows, from 50% down to 0.01%.
double
Density(size_t word) {
    static const double densities[] = {
        0.5, 0.2, 0.1, 0.05, 0.02, 0.01, 0.005, 0.002, 0.001, 0.0001};
    return densities[word % std::size(densities)];
}

constexpr size_t kVocabulary = 20;

Rows
RandomRows(size_t count, double null_ratio, std::mt19937& rng) {
    std::uniform_real_distribution<double> uniform(0, 1);
    Rows rows;
    for (size_t row = 0; row < count; ++row) {
        if (uniform(rng) < null_ratio) {
            rows.AddNull();
            continue;
        }
        std::string text = "filler";
        for (size_t word = 0; word < kVocabulary; ++word) {
            if (uniform(rng) < Density(word)) {
                text += " w" + std::to_string(word);
            }
        }
        rows.Add(std::move(text));
    }
    return rows;
}

Node
RandomTree(size_t depth, std::mt19937& rng) {
    const auto pick = rng() % 10;
    if (depth == 0 || pick < 3) {
        // The last id is in no row.
        return T("w" + std::to_string(rng() % (kVocabulary + 1)));
    }
    if (pick < 5) {
        return Not(RandomTree(depth - 1, rng));
    }
    std::vector<Node> children;
    for (size_t n = 2 + rng() % 3; n > 0; --n) {
        children.push_back(RandomTree(depth - 1, rng));
    }
    return pick < 8 ? And(std::move(children)) : Or(std::move(children));
}

TEST(TextBooleanMatch, Basic) {
    const auto text = BuildSealed(SmallRows());
    for (const auto& c : BasicCases()) {
        SCOPED_TRACE(c.query);
        ForEachStrategy([&](double ratio, bool reuse) {
            const auto hits =
                text.reader->BooleanMatchQuery(c.query, ratio, reuse);
            EXPECT_EQ(hits.size(), 7);
            EXPECT_EQ(Offsets(hits), c.hits);
        });
    }
}

class TextBooleanMatchRandom : public ::testing::TestWithParam<double> {};

TEST_P(TextBooleanMatchRandom, EqualsMultiLeaf) {
    std::mt19937 rng(20261222);
    // Not a multiple of 64, so the last word is partial.
    const auto rows = RandomRows(20003, GetParam(), rng);
    const auto sealed = BuildSealed(rows);
    const auto growing = BuildGrowing(rows, 3000);
    ASSERT_EQ(growing.reader->Count(), 20003);
    for (int i = 0; i < 200; ++i) {
        const auto tree = RandomTree(4, rng);
        ExpectSameAsMultiLeaf(*sealed.reader, tree);
        ExpectSameAsMultiLeaf(*growing.reader, tree);
        if (HasFatalFailure()) {
            return;
        }
    }
}

INSTANTIATE_TEST_SUITE_P(NullRatio,
                         TextBooleanMatchRandom,
                         ::testing::Values(0.0, 0.1, 0.5, 1.0));

TEST(TextBooleanMatch, TitleQuery) {
    std::mt19937 rng(7);
    Rows rows;
    const auto& phrases = TitlePhrases();
    for (size_t row = 0; row < 5000; ++row) {
        if (row % 10 == 0) {
            rows.AddNull();
            continue;
        }
        std::string text = "title";
        for (size_t n = rng() % 5; n > 0; --n) {
            const auto& phrase = phrases[rng() % phrases.size()];
            text += " " + phrase[rng() % phrase.size()];
        }
        rows.Add(std::move(text));
    }
    const auto text = BuildSealed(rows);
    ASSERT_GT(text.reader->BooleanMatchQuery(ToQuery(TitleFilter())).count(),
              0);
    ExpectSameAsMultiLeaf(*text.reader, TitleFilter());
}

// A word the analyzer drops matches nothing, so its negation matches every
// row that is not NULL.
TEST(TextBooleanMatch, StopWord) {
    Rows rows;
    rows.Add("the runner");
    rows.AddNull();
    rows.Add("running fast");
    const auto text = BuildSealed(rows, R"({"type":"english"})");
    const std::vector<QueryCase> cases{{"the", {}},
                                       {"NOT the", {0, 2}},
                                       {"running", {2}},
                                       {"running AND the", {}},
                                       {"running AND NOT the", {2}},
                                       {"runs OR the", {2}}};
    for (const auto& c : cases) {
        SCOPED_TRACE(c.query);
        ForEachStrategy([&](double ratio, bool reuse) {
            EXPECT_EQ(
                Offsets(text.reader->BooleanMatchQuery(c.query, ratio, reuse)),
                c.hits);
        });
    }
}

TEST(TextBooleanMatch, MultiTokenWordMatchesAnyToken) {
    Rows rows;
    for (const auto* value : {"foo", "bar", "baz", "foo bar"}) {
        rows.Add(value);
    }
    const auto text = BuildSealed(rows);
    ForEachStrategy([&](double ratio, bool reuse) {
        const auto hits =
            text.reader->BooleanMatchQuery("foo-bar", ratio, reuse);
        EXPECT_EQ(Offsets(hits),
                  Offsets(text.reader->MatchQuery("foo-bar", 1)));
        EXPECT_EQ(Offsets(hits), (std::vector<size_t>{0, 1, 3}));
    });
}

// A reader may expose more docs than the caller has room for.
TEST(TextBooleanMatch, DocsPastTheBufferAreDropped) {
    Rows rows;
    for (size_t i = 0; i < 1000; ++i) {
        std::string value = i % 3 == 0 ? "a b" : "b";
        // Rare enough to stay a doc list and to seek in b.
        if (i >= 98 && i < 102) {
            value += " c";
        }
        rows.Add(std::move(value));
    }
    const auto text = BuildSealed(rows);
    constexpr uint64_t kGuard = 0xDEADBEEFDEADBEEF;
    ForEachStrategy([&](double ratio, bool reuse) {
        for (const auto* query : {"a",
                                  "a AND b",
                                  "NOT a",
                                  "a OR b",
                                  "c",
                                  "c AND b",
                                  "c AND a",
                                  "c OR a",
                                  "NOT c",
                                  "b AND NOT c"}) {
            SCOPED_TRACE(query);
            std::vector<uint64_t> words{0, 0, kGuard, kGuard};
            text.storage->engine_->boolean_match_query(
                query, ratio, reuse, words.data(), 100);
            EXPECT_EQ(words[2], kGuard);
            EXPECT_EQ(words[3], kGuard);
            EXPECT_EQ(words[1] >> 36, 0) << "bits past row 100";
            const auto full = text.reader->BooleanMatchQuery(query);
            for (size_t i = 0; i < 100; ++i) {
                ASSERT_EQ(words[i / 64] >> (i % 64) & 1, full[i]) << i;
            }
        }
    });
}

TEST(TextBooleanMatch, V5IndexIsRejected) {
    const auto text = BuildSealed(SmallRows(),
                                  R"({"tokenizer":"standard"})",
                                  TANTIVY_INDEX_MINIMUM_VERSION);
    ASSERT_EQ(Offsets(text.reader->MatchQuery("a", 1)),
              (std::vector<size_t>{0, 1, 4}));
    try {
        text.reader->BooleanMatchQuery("a");
        ADD_FAILURE() << "accepted";
    } catch (const SegcoreError& e) {
        EXPECT_EQ(e.get_error_code(), ErrorCode::InvalidParameter);
    }
}

}  // namespace
}  // namespace milvus::index
