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

// A row-level text match leaf that runs after a selective predicate looks up
// only the rows that predicate left active (TryExecTextMatchOnCandidates).
// These tests check that the answer never depends on which path ran, and that
// the path taken is the intended one.

#include <gtest/gtest.h>

#include <algorithm>
#include <cstdlib>
#include <limits>
#include <numeric>
#include <random>
#include <string>
#include <utility>
#include <vector>

#include "common/Common.h"
#include "common/Consts.h"
#include "exec/expression/ExprCache.h"
#include "expr/ITypeExpr.h"
#include "folly/ScopeGuard.h"
#include "monitor/Monitor.h"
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

class CandidateRatio {
 public:
    explicit CandidateRatio(double ratio)
        : saved_(TEXT_MATCH_CANDIDATE_RATIO.exchange(ratio)) {
    }
    ~CandidateRatio() {
        TEXT_MATCH_CANDIDATE_RATIO.store(saved_);
    }

 private:
    double saved_;
};

// Rows that text match leaves have looked up through the candidate path.
double
SeekRows() {
    return milvus::monitor::internal_text_match_candidate_rows_total.Value();
}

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
    return ExecuteQueryExpr(node, segment, rows, MAX_TIMESTAMP);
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

// Filters that put text match leaves behind a sparse predicate, next to one,
// under NOT, and with minimum_should_match. Every leaf of the first group is
// served by an index, so the segment runs as one batch; the second group
// holds a raw-data leaf and runs in batches.
std::vector<expr::TypedExprPtr>
Filters(const std::vector<int64_t>& candidates) {
    const auto pk = PkIn(candidates);
    const auto raw = RawLeaf();
    const auto w = Word;
    return {
        And({pk, TextMatch(w(0))}),
        And({pk, TextMatch(w(3) + " " + w(40) + " " + w(3))}),
        And({pk, Or({TextMatch(w(1)), TextMatch(w(7)), TextMatch(w(1))})}),
        And({pk, TextMatch(w(0) + " " + w(1) + " " + w(2), 2)}),
        And({pk, TextMatch(w(0) + " " + w(0) + " " + w(5), 2)}),
        And({pk, Not(TextMatch(w(2)))}),
        And({pk, Or({Not(TextMatch(w(4))), TextMatch(w(9))})}),
        And({pk, TextMatch("absent"), TextMatch(w(0))}),
        Or({pk, TextMatch(w(6))}),
        And({Not(pk), TextMatch(w(8))}),

        And({pk, raw, TextMatch(w(0))}),
        And({pk, raw, TextMatch(w(3) + " " + w(40) + " " + w(3))}),
        And({pk, raw, Or({TextMatch(w(1)), TextMatch(w(7)), TextMatch(w(1))})}),
        And({pk, raw, TextMatch(w(0) + " " + w(0) + " " + w(5), 2)}),
        And({pk, raw, Not(TextMatch(w(2)))}),
        And({pk, raw, Or({Not(TextMatch(w(4))), TextMatch(w(9))})}),
        And({pk, raw, TextMatch("absent"), TextMatch(w(0))}),
        Or({And({pk, raw}), TextMatch(w(6))}),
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
    // A few candidates in each of the first two batches and many in the
    // last: a batched filter seeks through the first two, then finds too many
    // for the rows scanned and computes the segment-wide bitmap from there.
    std::vector<int64_t> sparse_then_dense = {
        7, 4000, batch - 1, batch, batch + 300, 2 * batch - 1};
    for (int64_t row = rows - 1; sparse_then_dense.size() < 400; --row) {
        sparse_then_dense.push_back(row);
    }
    return {
        {"none", {}},
        {"one", sample(1)},
        {"one per batch", {7, batch + 300, rows - 5}},
        {"sixty", sample(60)},
        {"sparse then dense", sparse_then_dense},
        {"a third", sample(rows / 3)},
        {"all", sample(rows)},
    };
}

// Runs every filter with the candidate path off and at three ratios, and
// expects the same rows each time. `cache_backed` says the expression cache
// is on, which holds the candidate path to about one row in 4096: four rows
// of this segment.
void
ExpectSameAcrossPaths(const SegmentInternalInterface* segment,
                      int64_t rows,
                      bool cache_backed) {
    for (const auto& set : CandidateSets(rows)) {
        const auto filters = Filters(set.pks);
        double seeks_at_full_ratio = 0;
        double seeks_at_low_ratio = 0;
        for (size_t i = 0; i < filters.size(); ++i) {
            BitsetType expected;
            {
                CandidateRatio off(0);
                const auto before = SeekRows();
                expected = RunFilter(filters[i], segment, rows);
                ASSERT_EQ(SeekRows(), before) << "ratio 0 must not seek";
            }
            // 1 seeks whenever the cache does not hold it back; 0.01 and
            // 0.001 stop at the batch whose candidates exceed that share of
            // the rows scanned, which for batched filters can come after
            // earlier batches were answered by seeking.
            for (const double ratio : {1.0, 0.01, 0.001}) {
                CandidateRatio on(ratio);
                const auto before = SeekRows();
                const auto got = RunFilter(filters[i], segment, rows);
                (ratio == 1.0 ? seeks_at_full_ratio : seeks_at_low_ratio) +=
                    SeekRows() - before;
                ASSERT_EQ(got.size(), expected.size());
                for (int64_t row = 0; row < rows; ++row) {
                    ASSERT_EQ(got[row], expected[row])
                        << "filter " << i << " candidates " << set.name
                        << " ratio " << ratio << " row " << row;
                }
            }
        }
        // The comparison above means little unless the intended path ran.
        const std::string name = set.name;
        if (name == "one per batch" || name == "sparse then dense") {
            // Sparse batches seek, with or without the cache.
            EXPECT_GT(seeks_at_full_ratio, 0) << name;
            EXPECT_GT(seeks_at_low_ratio, 0) << name;
        } else if (name == "sixty") {
            // More than the cache allows in any batch, few enough without it.
            if (cache_backed) {
                EXPECT_EQ(seeks_at_full_ratio, 0) << name;
                EXPECT_EQ(seeks_at_low_ratio, 0) << name;
            } else {
                EXPECT_GT(seeks_at_full_ratio, 0) << name;
            }
        } else if (name == "a third" || name == "all") {
            EXPECT_EQ(seeks_at_low_ratio, 0) << name;
        }
    }
}

}  // namespace

TEST(TextMatchCandidateTest, SealedMatchesSegmentWidePath) {
    auto schema = GenSchemaWithFlag();
    auto data = GenTitles(schema, kRows, 11);
    auto segment = CreateSealedWithFieldDataLoaded(schema, data);
    segment->CreateTextIndex(kText);
    ExpectSameAcrossPaths(segment.get(), kRows, false);
}

TEST(TextMatchCandidateTest, SealedMatchesSegmentWidePathWithExpressionCache) {
    // With the cache on, only the sparsest batches seek; the others read and
    // fill the cache, and mixing the two must not change any row. The cache
    // manager is a process singleton, so run in a child process, as its own
    // tests do.
    const auto previous_style = ::testing::FLAGS_gtest_death_test_style;
    auto restore_style = folly::makeGuard(
        [&] { ::testing::FLAGS_gtest_death_test_style = previous_style; });
    ::testing::FLAGS_gtest_death_test_style = "threadsafe";
    ASSERT_EXIT(
        {
            using milvus::exec::ExprResCacheManager;
            auto& mgr = ExprResCacheManager::Instance();
            milvus::exec::CacheConfig config;
            config.mode = milvus::exec::CacheMode::Memory;
            config.admission_threshold = 1;
            config.mem_min_eval_duration_us = 0;
            if (!mgr.SetConfig(config)) {
                std::_Exit(2);
            }
            mgr.Clear();
            ExprResCacheManager::SetEnabled(true);

            auto schema = GenSchemaWithFlag();
            auto data = GenTitles(schema, kRows, 13);
            auto segment = CreateSealedWithFieldDataLoaded(schema, data);
            segment->CreateTextIndex(kText);
            ExpectSameAcrossPaths(segment.get(), kRows, true);
            std::_Exit(::testing::Test::HasFailure() ? 1 : 0);
        },
        ::testing::ExitedWithCode(0),
        "");
}

TEST(TextMatchCandidateTest, GrowingMatchesSegmentWidePath) {
    auto schema = GenSchemaWithFlag();
    auto data = GenTitles(schema, kRows, 12);
    auto segment = CreateGrowingSegment(schema, empty_index_meta);
    auto offset = segment->PreInsert(kRows);
    segment->Insert(offset,
                    kRows,
                    data.row_ids_.data(),
                    data.timestamps_.data(),
                    data.owner);
    ExpectSameAcrossPaths(segment.get(), kRows, false);
}

TEST(TextMatchCandidateTest, GrowingBehindTextIndexMatchesSegmentWidePath) {
    // A growing text index commits on an interval. Rows inserted since the
    // last commit are visible to the filter but not to the index, and a text
    // match is NULL for them on either path.
    constexpr int64_t kIndexed = 9000;
    ScopedSegcoreConfigRestore restore;
    SegcoreConfig::default_config().set_growing_text_commit_interval_ms(
        60 * 60 * 1000);
    auto schema = GenSchemaWithFlag();
    auto segment = CreateGrowingSegment(schema, empty_index_meta);
    const auto insert = [&](const TextTestData& data, int64_t rows) {
        auto offset = segment->PreInsert(rows);
        segment->Insert(offset,
                        rows,
                        data.row_ids_.data(),
                        data.timestamps_.data(),
                        data.owner);
    };
    auto first = GenTitles(schema, kIndexed, 14);
    insert(first, kIndexed);
    // The first query commits what has been inserted; the interval then keeps
    // the rest out of the index for the length of the test.
    RunFilter(TextMatch(Word(0)), segment.get(), kIndexed);
    auto second = GenTitles(schema, kRows - kIndexed, 15, kIndexed);
    insert(second, kRows - kIndexed);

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

    ExpectSameAcrossPaths(segment.get(), kRows, false);
}
