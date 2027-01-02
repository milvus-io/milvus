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

// A row-level text match or phrase match leaf that runs after another predicate
// evaluates only the rows that predicate left active. These tests compare the
// results with those of the complete result and check how many rows were
// evaluated.
// TextMatchElementCandidateTest.cpp does the same for struct elements.

#include <gtest/gtest.h>

#include <algorithm>
#include <chrono>
#include <cstdint>
#include <limits>
#include <memory>
#include <numeric>
#include <optional>
#include <random>
#include <span>
#include <string>
#include <string_view>
#include <thread>
#include <utility>
#include <vector>

#include "cachinglayer/Manager.h"
#include "common/Consts.h"
#include "exec/QueryContext.h"
#include "exec/expression/EvalCtx.h"
#include "exec/expression/Expr.h"
#include "exec/expression/ExprCache.h"
#include "expr/ITypeExpr.h"
#include "index/Families.h"
#include "index/IndexCacheConfig.h"
#include "index/SingleCellIndexStorageTranslator.h"
#include "index/scalar/text/TextIndexBuilder.h"
#include "index/scalar/text/TextIndexReader.h"
#include "monitor/Monitor.h"
#include "pb/common.pb.h"
#include "query/ExecPlanNodeVisitor.h"
#include "segcore/SegcoreConfig.h"
#include "segcore/test_utils/TextMatchTestUtils.h"
#include "test_utils/SegcoreConfigUtils.h"

using namespace milvus;
using namespace milvus::query;
using namespace milvus::segcore;
using namespace milvus::segcore::text_test;

namespace {

const FieldId kPk(100);
const FieldId kText(101);
const FieldId kFlag(103);

// Evaluation batches of 8192 rows: three of them, the last one short.
constexpr int64_t kRows = 20000;

expr::TypedExprPtr
TextMatch(const std::string& query, int64_t min_should_match = 0) {
    proto::plan::GenericValue val;
    val.set_string_val(query);
    std::vector<proto::plan::GenericValue> extra(1);
    extra[0].set_int64_val(min_should_match);
    return std::make_shared<expr::UnaryRangeFilterExpr>(
        expr::ColumnInfo(kText, DataType::VARCHAR),
        proto::plan::OpType::TextMatch,
        val,
        extra);
}

expr::TypedExprPtr
PhraseMatch(const std::string& query, int64_t slop = 0) {
    proto::plan::GenericValue val;
    val.set_string_val(query);
    std::vector<proto::plan::GenericValue> extra(1);
    extra[0].set_int64_val(slop);
    return std::make_shared<expr::UnaryRangeFilterExpr>(
        expr::ColumnInfo(kText, DataType::VARCHAR),
        proto::plan::OpType::PhraseMatch,
        val,
        extra);
}

expr::TypedExprPtr
FuzzyMatch(const std::string& query, int64_t max_edit_distance) {
    proto::plan::GenericValue val;
    val.set_string_val(query);
    std::vector<proto::plan::GenericValue> extra(1);
    extra[0].set_int64_val(max_edit_distance);
    return std::make_shared<expr::UnaryRangeFilterExpr>(
        expr::ColumnInfo(kText, DataType::VARCHAR),
        proto::plan::OpType::TextMatchFuzzy,
        val,
        extra);
}

expr::TypedExprPtr
PkIn(const std::vector<int64_t>& pks) {
    std::vector<proto::plan::GenericValue> vals(pks.size());
    for (size_t i = 0; i < pks.size(); ++i) {
        vals[i].set_int64_val(pks[i]);
    }
    return std::make_shared<expr::TermFilterExpr>(
        expr::ColumnInfo(kPk, DataType::INT64), std::move(vals));
}

// True for every row, but read from raw data: a conjunction that holds it
// cannot run as one segment-wide batch, so it runs in batches.
expr::TypedExprPtr
RawLeaf() {
    proto::plan::GenericValue lowest;
    lowest.set_int64_val(std::numeric_limits<int64_t>::min());
    return std::make_shared<expr::UnaryRangeFilterExpr>(
        expr::ColumnInfo(kFlag, DataType::INT64),
        proto::plan::OpType::GreaterEqual,
        lowest,
        std::vector<proto::plan::GenericValue>{});
}

expr::TypedExprPtr
Binary(expr::LogicalBinaryExpr::OpType op,
       const std::vector<expr::TypedExprPtr>& children) {
    auto result = children.front();
    for (size_t i = 1; i < children.size(); ++i) {
        result =
            std::make_shared<expr::LogicalBinaryExpr>(op, result, children[i]);
    }
    return result;
}

expr::TypedExprPtr
And(const std::vector<expr::TypedExprPtr>& children) {
    return Binary(expr::LogicalBinaryExpr::OpType::And, children);
}

expr::TypedExprPtr
Or(const std::vector<expr::TypedExprPtr>& children) {
    return Binary(expr::LogicalBinaryExpr::OpType::Or, children);
}

expr::TypedExprPtr
Not(const expr::TypedExprPtr& child) {
    return std::make_shared<expr::LogicalUnaryExpr>(
        expr::LogicalUnaryExpr::OpType::LogicalNot, child);
}

BitsetType
RunFilter(const expr::TypedExprPtr& expr,
          const SegmentInternalInterface* segment,
          int64_t rows) {
    auto node =
        std::make_shared<plan::FilterBitsNode>(DEFAULT_PLANNODE_ID, expr);
    // A Strong read would first commit every row to a growing text index.
    return ExecuteQueryExpr(node,
                            segment,
                            rows,
                            MAX_TIMESTAMP,
                            proto::common::ConsistencyLevel::Bounded);
}

BitsetType
RunFullFilter(const expr::TypedExprPtr& expr,
              const SegmentInternalInterface* segment,
              int64_t rows) {
    ScopedDisableTextMatchCandidates full;
    return RunFilter(expr, segment, rows);
}

// The text test schema plus an INT64 column that no index serves.
SchemaPtr
GenSchemaWithFlag() {
    auto schema = GenTestSchema({}, true);
    schema->AddField(FieldMeta(
        FieldName("flag"), kFlag, DataType::INT64, false, std::nullopt));
    return schema;
}

std::string
Word(int rank) {
    return "w" + std::to_string(rank);
}

// `rows` rows whose primary keys are first_pk, first_pk + 1, ... and whose
// titles hold two to four words from a 50-word Zipf vocabulary, so a few
// words are in a large share of the rows and most are rare. One title in ten
// is NULL.
TextTestData
GenTitles(const SchemaPtr& schema,
          int64_t rows,
          uint64_t seed,
          int64_t first_pk = 0) {
    auto data = DataGen(schema, rows, 42, first_pk);
    auto* fields = data.raw_->mutable_fields_data();
    auto* pks = fields->at(0).mutable_scalars()->mutable_long_data();
    auto& text = fields->at(1);
    auto* strings = text.mutable_scalars()->mutable_string_data();
    std::vector<double> weights(50);
    for (size_t i = 0; i < weights.size(); ++i) {
        weights[i] = 1.0 / static_cast<double>(i + 1);
    }
    std::discrete_distribution<int> word(weights.begin(), weights.end());
    std::mt19937_64 rng(seed);
    for (int64_t row = 0; row < rows; ++row) {
        pks->set_data(row, first_pk + row);
        std::string title;
        const int words = 2 + static_cast<int>(rng() % 3);
        for (int i = 0; i < words; ++i) {
            title += (i > 0 ? " " : "") + Word(word(rng));
        }
        strings->set_data(row, title);
        if (rng() % 10 == 0) {
            text.mutable_scalars()->mutable_valid_data()->Set(row, false);
        }
    }
    return data;
}

void
ExpectSameRows(const BitsetType& got, const BitsetType& expected) {
    ASSERT_EQ(got.size(), expected.size());
    for (size_t row = 0; row < got.size(); ++row) {
        ASSERT_EQ(bool(got[row]), bool(expected[row])) << "row " << row;
    }
}

std::vector<int64_t>
SpreadPks(int64_t step, int64_t end = kRows) {
    std::vector<int64_t> pks;
    for (int64_t row = 0; row < end; row += step) {
        pks.push_back(row);
    }
    return pks;
}

struct Filter {
    expr::TypedExprPtr expr;
    // Whether a leaf looks rows up: it gets them from a predicate that runs
    // before it, and its reader supports batch evaluation.
    bool looks_up;
};

// Filters that put text and phrase match leaves behind a predicate, next to
// one, under NOT, and with minimum_should_match. With `raw`, a leaf that
// reads raw data makes the segment run in batches; without it every leaf is
// served by an index and the segment runs as one batch.
std::vector<Filter>
Filters(const std::vector<int64_t>& candidates, bool raw) {
    const auto w = Word;
    std::vector<expr::TypedExprPtr> front{PkIn(candidates)};
    if (raw) {
        front.push_back(RawLeaf());
    }
    const auto behind = [&](std::vector<expr::TypedExprPtr> leaves) {
        leaves.insert(leaves.begin(), front.begin(), front.end());
        return And(leaves);
    };
    return {
        {behind({TextMatch(w(0))}), true},
        {behind({TextMatch(w(3) + " " + w(40) + " " + w(3))}), true},
        {behind({Or({TextMatch(w(1)), TextMatch(w(7)), TextMatch(w(1))})}),
         true},
        {behind({TextMatch(w(0) + " " + w(1) + " " + w(2), 2)}), true},
        {behind({TextMatch(w(0) + " " + w(0) + " " + w(5), 2)}), true},
        {behind({Not(TextMatch(w(2)))}), true},
        {behind({Or({Not(TextMatch(w(4))), TextMatch(w(9))})}), true},
        {behind({TextMatch("absent"), TextMatch(w(0))}), true},
        {behind({PhraseMatch(w(0) + " " + w(1))}), true},
        {behind({PhraseMatch(w(0) + " " + w(0))}), true},
        // One token is answered as a text match.
        {behind({PhraseMatch(w(2))}), true},
        {behind({Not(PhraseMatch(w(0) + " " + w(2)))}), true},
        {behind({Or(
             {PhraseMatch(w(0) + " " + w(3)), PhraseMatch("absent " + w(1))})}),
         true},
        {behind({PhraseMatch(w(1) + " " + w(0), 2)}), true},
        // Fuzzy match uses the full result.
        {behind({FuzzyMatch(w(1), 1)}), false},
        // The raw leaf runs last. Otherwise the text leaf gets the rows that
        // are not candidates.
        {Or({And(front), TextMatch(w(6))}), !raw},
        // The text leaf runs first.
        {And({Not(And(front)), TextMatch(w(8))}), false},
    };
}

struct CandidateSet {
    const char* name;
    std::vector<int64_t> pks;
};

// Primary keys are row offsets, so each set places its candidates in known
// evaluation batches.
std::vector<CandidateSet>
CandidateSets(int64_t rows) {
    const int64_t batch = DEFAULT_EXEC_EVAL_EXPR_BATCH_SIZE;
    std::mt19937_64 rng(7);
    const auto sample = [&](int64_t count) {
        std::vector<int64_t> all(rows);
        std::iota(all.begin(), all.end(), 0);
        std::shuffle(all.begin(), all.end(), rng);
        all.resize(count);
        return all;
    };
    // A few candidates in each of the first two batches and many in the last.
    std::vector<int64_t> sparse_then_dense = {
        7, 4000, batch - 1, batch, batch + 300, 2 * batch - 1};
    for (int64_t row = rows - 1; sparse_then_dense.size() < 3000; --row) {
        sparse_then_dense.push_back(row);
    }
    return {
        {"none", {}},
        {"one", sample(1)},
        {"one per batch", {7, batch + 300, rows - 5}},
        {"fifty", sample(50)},
        {"sparse then dense", sparse_then_dense},
        {"a third", sample(rows / 3)},
        {"all", sample(rows)},
    };
}

// How the expression cache takes part in a run.
enum class Cache {
    Off,
    // On, and emptied before each run.
    Cold,
    // On, and already holding the bitmap of every leaf.
    Hot,
};

// Compare lookups with a full scan and check which of them a filter uses.
void
ExpectSameAcrossPaths(const SegmentInternalInterface* segment,
                      int64_t rows,
                      Cache cache) {
    for (const auto& set : CandidateSets(rows)) {
        for (const bool raw : {false, true}) {
            const auto filters = Filters(set.pks, raw);
            for (size_t i = 0; i < filters.size(); ++i) {
                SCOPED_TRACE(std::string(set.name) + ", filter " +
                             std::to_string(i) + (raw ? ", batched" : ""));
                const auto before = TextMatchLookups();
                const auto expected =
                    RunFullFilter(filters[i].expr, segment, rows);
                ASSERT_EQ(TextMatchLookups(), before);
                if (cache == Cache::Cold) {
                    exec::ExprResCacheManager::Instance().Clear();
                }
                const auto got = RunFilter(filters[i].expr, segment, rows);
                const auto lookups = TextMatchLookups() - before;
                ExpectSameRows(got, expected);
                if (cache == Cache::Hot || !filters[i].looks_up) {
                    EXPECT_EQ(lookups, 0);
                } else if (std::string_view(set.name) == "one per batch") {
                    EXPECT_GT(lookups, 0);
                }
            }
        }
    }
}

// An index of an old version is built on disk, in `local_dir`.
std::unique_ptr<index::TextIndexStorage>
BuildTextIndex(const TextTestData& data,
               uint32_t tantivy_index_version,
               std::string local_dir = "") {
    const auto& titles =
        data.raw_->fields_data(1).scalars().string_data().data();
    std::vector<std::string_view> views(titles.begin(), titles.end());
    index::TextIndexBuildParams params{
        .field_name = "text",
        .tantivy_index_version = tantivy_index_version,
        .unique_id = "text_match_candidate_test",
        .local_dir = std::move(local_dir)};
    index::TextIndexBuilder builder(std::move(params));
    builder.AddBatch(
        {std::span<const std::string_view>(views), ValidityView{}});
    return std::move(*std::move(builder).Finish(views.size())).IntoStorage();
}

const index::ReaderCaps kTextCaps{.text_match = true};

// Gives a sealed segment this text index in place of one it builds itself.
void
InstallTextIndex(SegmentSealed* segment,
                 std::shared_ptr<index::TextIndex> text_index,
                 int64_t rows) {
    LoadIndexInfo info{};
    info.field_id = kText.get();
    info.field_type = DataType::VARCHAR;
    info.element_type = DataType::NONE;
    info.index_id = 9001;
    info.index_engine_version = 3;
    info.index_family = std::string(index::families::kText);
    info.index_value_type = DataType::VARCHAR;
    info.index_caps = kTextCaps;
    info.num_rows = rows;
    info.index_params = {{index::INDEX_TYPE, index::INVERTED_INDEX_TYPE}};
    info.index = std::move(text_index);
    info.load_resource_request = LoadResourceRequest{};
    auto* sealed = dynamic_cast<ChunkedSegmentSealedImpl*>(segment);
    ASSERT_NE(sealed, nullptr);
    sealed->TestLoadIndex(info, true, nullptr);
}

}  // namespace

TEST(TextMatchCandidateTest, SealedMatchesSegmentWidePath) {
    auto schema = GenSchemaWithFlag();
    auto data = GenTitles(schema, kRows, 11);
    auto segment = CreateSealedWithFieldDataLoaded(schema, data);
    segment->CreateTextIndex(kText);
    ExpectSameAcrossPaths(segment.get(), kRows, Cache::Off);
}

// A segment that has lost its text index must keep failing. The rows a
// predicate in front picks out are not simply unmatched.
TEST(TextMatchCandidateTest, MissingTextIndexStaysAnError) {
    auto schema = GenSchemaWithFlag();
    auto data = GenTitles(schema, kRows, 16);
    auto segment = CreateSealedWithFieldDataLoaded(schema, data);
    for (const auto& leaf : {TextMatch(Word(0)), PhraseMatch("w0 w1")}) {
        const auto filter = And({PkIn({5, 900}), leaf});
        EXPECT_ANY_THROW(RunFullFilter(filter, segment.get(), kRows));
        EXPECT_ANY_THROW(RunFilter(filter, segment.get(), kRows));
    }
}

TEST(TextMatchCandidateTest, EvaluatesOnlyTheWantedRows) {
    auto schema = GenSchemaWithFlag();
    auto data = GenTitles(schema, kRows, 17);
    auto segment = CreateSealedWithFieldDataLoaded(schema, data);
    segment->CreateTextIndex(kText);
    for (const auto& leaf : {TextMatch(Word(0)),
                             TextMatch(Word(40)),
                             TextMatch("absent"),
                             PhraseMatch(Word(0) + " " + Word(1))}) {
        for (const int64_t step : {2, 7, 1000}) {
            const auto pks = SpreadPks(step);
            // With the raw leaf the filter runs in batches.
            for (const auto& filter :
                 {And({PkIn(pks), leaf}), And({PkIn(pks), RawLeaf(), leaf})}) {
                const auto expected =
                    RunFullFilter(filter, segment.get(), kRows);
                const auto before = TextMatchLookups();
                ExpectSameRows(RunFilter(filter, segment.get(), kRows),
                               expected);
                EXPECT_EQ(TextMatchLookups() - before, pks.size()) << step;
            }
        }
    }
}

TEST(TextMatchCandidateTest, PreparedBatchesPreservePositionsAndValidity) {
    auto schema = GenSchemaWithFlag();
    auto data = text_test::DataGen(schema, kRows);
    auto* text = data.raw_->mutable_fields_data(1)->mutable_scalars();
    for (int64_t row = 0; row < kRows; ++row) {
        text->mutable_string_data()->set_data(
            row, row == 11 || row == 8204 ? "other" : "common title");
    }
    text->mutable_valid_data()->Set(10, false);
    auto segment = CreateSealedWithFieldDataLoaded(schema, data);
    segment->CreateTextIndex(kText);
    auto reader = CreateSealedTextReader(*segment, kText);
    ASSERT_NE(reader, nullptr);

    // Model a snapshot where the last visible document is not indexed yet.
    constexpr int64_t visible = kRows + 1;
    const auto& match = TextReader(*reader);
    const auto check_query = [&](index::TextQueryKind kind,
                                 std::string_view text,
                                 uint32_t parameter) {
        SCOPED_TRACE(std::string(text));
        const auto query = match.Prepare(kind, text, parameter);
        const auto check = [&](const index::TextMatchInput& input) {
            auto result = query->Match(input);
            ASSERT_TRUE(result.has_value());
            const auto count = input.offsets.empty() ? input.mask.size()
                                                     : input.offsets.size();
            ASSERT_EQ(result->hits.size(), count);
            ASSERT_EQ(result->valid.size(), result->hits.size());
            for (int64_t i = 0; i < static_cast<int64_t>(count); ++i) {
                const auto doc =
                    input.offsets.empty() ? input.start + i : input.offsets[i];
                const bool selected = input.mask.empty() || input.mask[i];
                const bool valid = doc < input.covered && doc != 10;
                EXPECT_EQ(result->hits[i],
                          selected && valid && doc != 11 && doc != 8204)
                    << i;
                EXPECT_EQ(result->valid[i], !selected || valid) << i;
            }
        };

        // Cross a word boundary in the output. The mask indexes slots, even
        // when a repeated document is selected in only one of them.
        constexpr int64_t size = 67;
        std::vector<int32_t> offsets(size, 0);
        offsets[0] = kRows - 1;
        offsets[1] = 10;
        offsets[2] = 11;
        offsets[3] = 10;
        offsets[63] = kRows;
        offsets[64] = kRows - 1;
        offsets[65] = kRows;
        TargetBitmap mask(size, false);
        for (const auto i : {0, 1, 2, 63, 64, 66}) {
            mask.set(i);
        }
        check({kRows, visible, 0, offsets, mask.view()});

        // Start over with unsorted, repeated offsets and no mask.
        // The first window crosses 8192. Its first bit (12) hits, while
        // the same bit in the next window (8204) must be clear.
        const std::vector<int32_t> earlier{8204, 8192, 12, 8191, 12};
        const index::TextMatchInput again{kRows, visible, 0, earlier};
        check(again);

        // The last sequential batch includes the last covered document and the
        // first uncovered one. The index can also hold uncovered documents.
        const auto start = visible - size;
        mask.set(65);
        check({kRows, visible, start, {}, mask.view()});
        check({65, visible, 0, {}, mask.view()});
        const std::vector<int32_t> edge{66, 65, 64};
        check({65, visible, 0, edge});
        mask.reset();
        check({kRows, visible, start, {}, mask.view()});

        // Borrowing a mask must neither change the input nor read the
        // neighboring bits of an unaligned slice.
        TargetBitmap parent(128, true);
        parent.reset(10);
        parent.reset(66);
        const auto original = parent.clone();
        check({kRows, visible, 0, {}, parent.view(0, 67)});
        check({kRows, visible, 0, {}, parent.view(3, 67)});
        check({62, visible, 0, {}, parent.view(0, 67)});
        ExpectSameRows(parent, original);

        TargetBitmap dense(visible, true);
        check({kRows, visible, 0, {}, dense.view()});
        EXPECT_ANY_THROW(query->Match({kRows, visible, 0, edge, mask.view()}));
        EXPECT_ANY_THROW(
            query->Match({kRows, visible, start + 1, {}, mask.view()}));

        // Rewind once, then advance one document at a time through a NULL,
        // a miss and hits.
        for (int32_t doc = 3; doc < 64; ++doc) {
            check({kRows, visible, 0, {&doc, 1}});
        }

        auto full = query->Match({kRows, visible}).value();
        TargetBitmap expected(visible, true);
        expected.reset(10);
        expected.reset(kRows);
        ExpectSameRows(full.valid, expected);
        expected.reset(11);
        expected.reset(8204);
        ExpectSameRows(full.hits, expected);

        // The snapshot contains hits past the coverage boundary. Even when
        // that boundary splits a bitmap word, the whole tail must be NULL.
        auto clipped = query->Match({63, 66}).value();
        expected.resize(66);
        expected.reset(63);
        expected.reset(64);
        expected.reset(65);
        ExpectSameRows(clipped.hits, expected);
        expected.set(11);
        ExpectSameRows(clipped.valid, expected);
        EXPECT_ANY_THROW(query->Match({visible, visible}));
        EXPECT_ANY_THROW(query->Match({kRows, kRows - 1}));
    };
    check_query(index::TextQueryKind::Match, "common", 1);
    check_query(index::TextQueryKind::Phrase, "common title", 0);

    const int32_t one[] = {0};
    EXPECT_FALSE(match.Prepare(index::TextQueryKind::Fuzzy, "common", 1)
                     ->Match({kRows, visible, 0, one})
                     .has_value());
}

TEST(TextMatchCandidateTest, InterleavedQueriesOutliveTheirReader) {
    auto schema = GenSchemaWithFlag();
    auto data = text_test::DataGen(schema, kRows);
    auto* titles = data.raw_->mutable_fields_data(1)
                       ->mutable_scalars()
                       ->mutable_string_data();
    TargetBitmap even(kRows, false);
    for (int64_t row = 0; row < kRows; ++row) {
        titles->set_data(row, row % 2 == 0 ? "alpha" : "beta gamma");
        if (row % 2 == 0) {
            even.set(row);
        }
    }
    auto segment = CreateSealedWithFieldDataLoaded(schema, data);
    segment->CreateTextIndex(kText);
    auto reader = CreateSealedTextReader(*segment, kText);
    ASSERT_NE(reader, nullptr);
    const auto& match = TextReader(*reader);
    const auto word = match.Prepare(index::TextQueryKind::Match, "alpha", 1);
    const auto phrase =
        match.Prepare(index::TextQueryKind::Phrase, "beta gamma", 0);
    // The queries keep the snapshot alive.
    reader.reset();

    const int32_t offsets[] = {0, 1, kRows - 1};
    const index::TextMatchInput sparse{kRows, kRows, 0, offsets};
    const auto check = [&](index::ITextMatchQuery& query, bool first) {
        auto result = query.Match(sparse);
        ASSERT_TRUE(result.has_value());
        ASSERT_EQ(result->hits.size(), 3);
        EXPECT_EQ(result->hits[0], first);
        EXPECT_EQ(result->hits[1], !first);
        EXPECT_EQ(result->hits[2], !first);
    };
    check(*word, true);
    check(*phrase, false);

    TargetBitmap all(kRows, true);
    const index::TextMatchInput dense{kRows, kRows, 0, {}, all.view()};
    ExpectSameRows(word->Match(dense).value().hits, even);
    check(*phrase, false);
    ExpectSameRows(word->Match({kRows, kRows}).value().hits, even);
    even.flip();
    ExpectSameRows(phrase->Match(dense).value().hits, even);
    ExpectSameRows(phrase->Match({kRows, kRows}).value().hits, even);
}

TEST(TextMatchCandidateTest, SealedMatchesSegmentWidePathWithExpressionCache) {
    // A result in the cache answers first. Without one, the wanted rows are
    // evaluated, and a condition that comes back stores its full result. Mixing
    // them must not change any row.
    ExpectPassesWithCache([] {
        auto schema = GenSchemaWithFlag();
        auto data = GenTitles(schema, kRows, 13);
        auto segment = CreateSealedWithFieldDataLoaded(schema, data);
        segment->CreateTextIndex(kText);
        const auto hits = [] {
            return milvus::monitor::internal_expr_cache_hit_total.Value();
        };
        const auto before = hits();
        ExpectSameAcrossPaths(segment.get(), kRows, Cache::Cold);

        // A reference filter may short-circuit a leaf that runs first after
        // reordering. Warm the text leaves independently of predicate order.
        const auto warm = [&](const auto& self,
                              const expr::TypedExprPtr& node) -> void {
            if (dynamic_cast<const expr::UnaryRangeFilterExpr*>(node.get())) {
                RunFilter(node, segment.get(), kRows);
            }
            for (const auto& child : node->inputs()) {
                self(self, child);
            }
        };
        for (const auto& filter : Filters({}, false)) {
            warm(warm, filter.expr);
        }
        ExpectSameAcrossPaths(segment.get(), kRows, Cache::Hot);
        EXPECT_GT(hits(), before);
    });
}

TEST(TextMatchCandidateTest, ConditionsThatComeBackFillTheCache) {
    ExpectPassesWithCache([] {
        auto schema = GenSchemaWithFlag();
        auto data = GenTitles(schema, kRows, 17);
        auto segment = CreateSealedWithFieldDataLoaded(schema, data);
        segment->CreateTextIndex(kText);
        const auto lookups = [&](const expr::TypedExprPtr& filter,
                                 bool cache_leaves = true) {
            auto context = std::make_shared<exec::QueryContext>(
                DEAFULT_QUERY_ID, segment.get(), kRows, MAX_TIMESTAMP);
            context->set_read_snapshot(segment->CaptureReadSnapshot());
            context->set_enable_sub_expr_cache_write(cache_leaves);
            plan::PlanFragment fragment(std::make_shared<plan::FilterBitsNode>(
                DEFAULT_PLANNODE_ID, filter));
            const auto before = TextMatchLookups();
            ExecPlanNodeVisitor::ExecuteTask(fragment, context);
            return static_cast<size_t>(TextMatchLookups() - before);
        };
        const auto cached = [] {
            return exec::ExprResCacheManager::Instance().GetEntryCount();
        };
        const auto pks = SpreadPks(133);
        for (const auto& leaf :
             {TextMatch(Word(0)), PhraseMatch(Word(0) + " " + Word(1))}) {
            const auto filter = And({PkIn(pks), leaf});
            exec::ExprResCacheManager::SetEnabled(false);
            const auto hits = RunFilter(leaf, segment.get(), kRows);
            const auto misses = RunFilter(Not(leaf), segment.get(), kRows);
            exec::ExprResCacheManager::SetEnabled(true);
            // The cache decides what is slow and frequent enough. The query
            // that reaches both computes the full result as well.
            for (const uint8_t threshold : {1, 2, 3}) {
                SCOPED_TRACE(static_cast<int>(threshold));
                ConfigureCache(0, threshold);
                for (int run = 0; run < 3; ++run) {
                    EXPECT_EQ(lookups(filter, false), pks.size());
                    EXPECT_EQ(cached(), 0);
                }
                for (int run = 1; run <= threshold; ++run) {
                    EXPECT_EQ(lookups(filter), pks.size());
                    EXPECT_EQ(cached(), run == threshold ? 1 : 0);
                }
                // The result serves other filters with this condition too.
                EXPECT_EQ(lookups(filter), 0);
                EXPECT_EQ(lookups(And({PkIn({5, 6, 7}), leaf})), 0);
                ExpectSameRows(RunFilter(leaf, segment.get(), kRows), hits);
                ExpectSameRows(RunFilter(Not(leaf), segment.get(), kRows),
                               misses);
            }
            for (const bool enabled : {true, false}) {
                ConfigureCache(60'000'000);
                exec::ExprResCacheManager::SetEnabled(enabled);
                for (int run = 0; run < 3; ++run) {
                    EXPECT_EQ(lookups(filter), pks.size()) << enabled;
                }
                EXPECT_EQ(cached(), 0);
            }
            exec::ExprResCacheManager::SetEnabled(true);
        }

        // In batches, the first one that is slow enough makes the decision.
        const auto filter =
            And({PkIn(pks), RawLeaf(), PhraseMatch(Word(0) + " " + Word(1))});
        ConfigureCache(0, 2);
        EXPECT_EQ(lookups(filter), pks.size());
        EXPECT_EQ(lookups(filter),
                  SpreadPks(133, DEFAULT_EXEC_EVAL_EXPR_BATCH_SIZE).size());
        EXPECT_EQ(lookups(filter), 0);
        EXPECT_EQ(cached(), 1);
    });
}

TEST(TextMatchCandidateTest, AnyBatchCanFillTheCache) {
    // The time of all batches counts, so a condition can become slow enough for
    // the cache in the middle of a segment.
    ExpectPassesWithCache([] {
        auto schema = GenSchemaWithFlag();
        auto data = GenTitles(schema, kRows, 17);
        auto segment = CreateSealedWithFieldDataLoaded(schema, data);
        segment->CreateTextIndex(kText);
        const auto leaf = PhraseMatch(Word(0) + " " + Word(1));
        const auto filter = And({PkIn(SpreadPks(7)), RawLeaf(), leaf});
        const auto expected = RunFullFilter(filter, segment.get(), kRows);
        exec::ExprResCacheManager::SetEnabled(false);
        const auto full = RunFilter(leaf, segment.get(), kRows);
        exec::ExprResCacheManager::SetEnabled(true);

        constexpr int64_t kBatch = DEFAULT_EXEC_EVAL_EXPR_BATCH_SIZE;
        for (int64_t slow = 0; slow * kBatch < kRows; ++slow) {
            SCOPED_TRACE(slow);
            ConfigureCache(60'000'000);
            auto query = std::make_shared<exec::QueryContext>(
                DEAFULT_QUERY_ID, segment.get(), kRows, MAX_TIMESTAMP);
            query->set_read_snapshot(segment->CaptureReadSnapshot());
            exec::ExecContext context(query.get());
            exec::ExprSet exprs({filter}, &context);
            exec::EvalCtx eval(&context);
            std::vector<VectorPtr> batch;
            const auto before = TextMatchLookups();
            for (int64_t i = 0; i * kBatch < kRows; ++i) {
                if (i == slow) {
                    ConfigureCache(0);
                }
                exprs.Eval(0, 1, true, eval, batch);
                auto column = std::dynamic_pointer_cast<ColumnVector>(batch[0]);
                const auto size = column->size();
                TargetBitmapView hits(column->GetRawData(), size);
                TargetBitmapView valid(column->GetValidRawData(), size);
                for (int64_t row = 0; row < size; ++row) {
                    ASSERT_EQ(hits[row] && valid[row],
                              expected[i * kBatch + row])
                        << "batch " << i << ", row " << row;
                }
            }
            const auto end = std::min(kRows, (slow + 1) * kBatch);
            EXPECT_EQ(TextMatchLookups() - before, SpreadPks(7, end).size());
            ExpectSameRows(RunFilter(leaf, segment.get(), kRows), full);
        }
    });
}

TEST(TextMatchCandidateTest, CachedResultNeedsNoTextIndex) {
    // The text index may have been evicted from memory. A bitmap in the
    // expression cache then answers without loading it again.
    ExpectPassesWithCache([] {
        auto schema = GenSchemaWithFlag();
        auto data = GenTitles(schema, kRows, 18);
        auto segment = CreateSealedWithFieldDataLoaded(schema, data);
        using Storage = index::TextIndexStorage;
        constexpr std::chrono::milliseconds kLoadTime{20};
        int loads = 0;
        index::IndexCacheConfig config{
            "text_match_candidate_test",
            cachinglayer::Meta{cachinglayer::StorageType::MEMORY,
                               cachinglayer::CellIdMappingMode::ALWAYS_ZERO,
                               cachinglayer::CellDataType::OTHER,
                               CacheWarmupPolicy::CacheWarmupPolicy_Disable,
                               /*support_eviction=*/true},
            {1024 * 1024, 0},
            {},
            4096};
        auto slot =
            cachinglayer::Manager::GetInstance().CreateCacheSlot<Storage>(
                std::make_unique<
                    index::SingleCellIndexStorageTranslator<Storage>>(
                    config,
                    false,
                    [&](OpContext*)
                        -> folly::coro::Task<std::unique_ptr<Storage>> {
                        ++loads;
                        std::this_thread::sleep_for(kLoadTime);
                        co_return BuildTextIndex(
                            data, index::TANTIVY_INDEX_LATEST_VERSION);
                    }));
        InstallTextIndex(
            segment.get(),
            std::make_shared<index::TextIndex>(
                slot,
                index::IndexMetadata{
                    kTextCaps, index::Domain::Row, DataType::VARCHAR, kRows}),
            kRows);

        const auto leaf = TextMatch(Word(0));
        const auto all = RunFilter(leaf, segment.get(), kRows);
        ASSERT_EQ(loads, 1);
        ASSERT_TRUE(slot->ManualEvictAll());

        const auto got =
            RunFilter(And({PkIn({5, 6, 7}), leaf}), segment.get(), kRows);
        EXPECT_EQ(loads, 1);
        for (const int64_t row : {5, 6, 7}) {
            EXPECT_EQ(bool(got[row]), bool(all[row])) << row;
        }
        // Without the bitmap, the index is needed after all.
        exec::ExprResCacheManager::Instance().Clear();
        RunFilter(And({PkIn({5, 6, 7}), leaf}), segment.get(), kRows);
        EXPECT_EQ(loads, 2);

        // Only the loading takes long enough for the cache. The second query
        // stores the result, and no other one loads the index again.
        ConfigureCache(std::chrono::microseconds(kLoadTime).count(), 2);
        for (int run = 0; run < 4; ++run) {
            slot->ManualEvictAll();
            RunFilter(And({PkIn({5, 6, 7}), leaf}), segment.get(), kRows);
        }
        EXPECT_EQ(loads, 4);
    });
}

TEST(TextMatchCandidateTest, IndexWithoutRowOffsetsReadsWholeLists) {
    // The posting lists of an old index do not hold row offsets, so nothing
    // can be looked up in it.
    auto schema = GenSchemaWithFlag();
    auto data = GenTitles(schema, kRows, 19);
    auto segment = CreateSealedWithFieldDataLoaded(schema, data);
    std::shared_ptr<const index::TextIndexStorage> storage =
        BuildTextIndex(data,
                       index::TANTIVY_INDEX_MINIMUM_VERSION,
                       TestLocalPath + "text_match_candidate_test");
    InstallTextIndex(
        segment.get(), std::make_shared<index::TextIndex>(storage), kRows);
    for (const auto& leaf :
         {TextMatch(Word(0)), PhraseMatch(Word(0) + " " + Word(1))}) {
        const auto filter = And({PkIn({5, 900, 19000}), leaf});
        const auto expected = RunFullFilter(filter, segment.get(), kRows);
        const auto before = TextMatchLookups();
        ExpectSameRows(RunFilter(filter, segment.get(), kRows), expected);
        EXPECT_EQ(TextMatchLookups(), before);
    }
}

// Rows go into a growing text index only when it commits, on an interval. With
// this one, the first query commits what has been inserted by then, and nothing
// else does, so the tests do not depend on the speed of the machine.
constexpr int64_t kOneCommitMs = 60 * 60 * 1000;

void
Insert(SegmentGrowing* segment, const TextTestData& data, int64_t rows) {
    const auto offset = segment->PreInsert(rows);
    segment->Insert(offset,
                    rows,
                    data.row_ids_.data(),
                    data.timestamps_.data(),
                    data.owner);
}

TEST(TextMatchCandidateTest, GrowingMatchesSegmentWidePath) {
    ScopedSegcoreConfigRestore restore;
    SegcoreConfig::default_config().set_growing_text_commit_interval_ms(
        kOneCommitMs);
    auto schema = GenSchemaWithFlag();
    auto segment = CreateGrowingSegment(schema, empty_index_meta);
    Insert(segment.get(), GenTitles(schema, kRows, 12), kRows);
    ExpectSameAcrossPaths(segment.get(), kRows, Cache::Off);
}

TEST(TextMatchCandidateTest, GrowingIgnoresTheExpressionCache) {
    // The cache keeps nothing for a growing segment, so it must not send the
    // leaf to the whole lists.
    ExpectPassesWithCache([] {
        ScopedSegcoreConfigRestore restore;
        SegcoreConfig::default_config().set_growing_text_commit_interval_ms(
            kOneCommitMs);
        auto schema = GenSchemaWithFlag();
        auto segment = CreateGrowingSegment(schema, empty_index_meta);
        Insert(segment.get(), GenTitles(schema, kRows, 12), kRows);
        const auto pks = SpreadPks(133);
        const auto before = TextMatchLookups();
        RunFilter(And({PkIn(pks), RawLeaf(), TextMatch(Word(0))}),
                  segment.get(),
                  kRows);
        EXPECT_EQ(TextMatchLookups() - before, pks.size());
    });
}

TEST(TextMatchCandidateTest, GrowingBehindTextIndexMatchesSegmentWidePath) {
    // Rows inserted since the last commit are visible to the filter but not to
    // the text index, and a text match is NULL for them on either path.
    constexpr int64_t kIndexed = 9000;
    ScopedSegcoreConfigRestore restore;
    SegcoreConfig::default_config().set_growing_text_commit_interval_ms(
        kOneCommitMs);
    auto schema = GenSchemaWithFlag();
    auto segment = CreateGrowingSegment(schema, empty_index_meta);
    Insert(segment.get(), GenTitles(schema, kIndexed, 14), kIndexed);
    RunFilter(TextMatch(Word(0)), segment.get(), kIndexed);
    Insert(segment.get(),
           GenTitles(schema, kRows - kIndexed, 15, kIndexed),
           kRows - kIndexed);

    // NOT of a text match is true for an indexed row with a title and NULL
    // for a row the index does not cover.
    const auto not_absent =
        RunFilter(Not(TextMatch("absent")), segment.get(), kRows);
    int64_t indexed_hits = 0;
    for (int64_t row = 0; row < kRows; ++row) {
        if (row < kIndexed) {
            indexed_hits += not_absent[row];
        } else {
            ASSERT_FALSE(not_absent[row])
                << "row " << row << " is already in the text index";
        }
    }
    ASSERT_GT(indexed_hits, 0);

    ExpectSameAcrossPaths(segment.get(), kRows, Cache::Off);
}
