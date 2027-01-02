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

// A text match or phrase match on a text field inside an array of structs looks
// up only the struct elements selected in the current batch.
// Those come from the rows a filter in front has kept, from a sibling predicate
// inside MATCH_*, or as explicit offsets from the operators that evaluate a
// predicate for chosen rows or elements. These tests compare every way in with
// the segment-wide path.

#include <folly/ScopeGuard.h>
#include <gtest/gtest.h>

#include <algorithm>
#include <memory>
#include <numeric>
#include <random>
#include <string>
#include <utility>
#include <vector>

#include "common/Common.h"
#include "common/Consts.h"
#include "common/FieldMeta.h"
#include "common/Schema.h"
#include "exec/QueryContext.h"
#include "exec/expression/EvalCtx.h"
#include "exec/expression/Expr.h"
#include "expr/ITypeExpr.h"
#include "pb/common.pb.h"
#include "plan/PlanNode.h"
#include "query/Plan.h"
#include "query/PlanNode.h"
#include "segcore/SegcoreConfig.h"
#include "segcore/SegmentGrowing.h"
#include "segcore/SegmentGrowingImpl.h"
#include "segcore/Utils.h"
#include "segcore/test_utils/TextMatchTestUtils.h"
#include "test_utils/DataGen.h"
#include "test_utils/SegcoreConfigUtils.h"
#include "test_utils/storage_test_utils.h"

using namespace milvus;
using namespace milvus::query;
using namespace milvus::segcore;

namespace {

const FieldId kScore(210);
const FieldId kBody(220);
constexpr int64_t kRows = 3000;
// The text index of the growing segment has taken in only these rows. A Strong
// read would commit the others first, so the tests read at Bounded.
constexpr int64_t kCovered = kRows * 2 / 3;
constexpr auto kLevel = proto::common::ConsistencyLevel::Bounded;

// Compare the normal execution with a segment-wide reference.
// Return the number of elements actually looked up by the normal execution.
template <typename Run>
double
ExpectSame(const Run& run) {
    const auto before = text_test::TextMatchLookups();
    const auto expected = [&] {
        text_test::ScopedDisableTextMatchCandidates disable;
        return run();
    }();
    EXPECT_EQ(text_test::TextMatchLookups(), before);
    EXPECT_TRUE(run() == expected);
    return text_test::TextMatchLookups() - before;
}

// A primary key and a nullable array of structs with a score and a text. With
// `null_elements` texts can be NULL, too.
SchemaPtr
MakeSchema(bool null_elements) {
    auto schema = std::make_shared<Schema>();
    const auto pk = schema->AddDebugField("id", DataType::INT64);
    schema->set_primary_field_id(pk);
    for (const auto id : {kScore, kBody}) {
        proto::schema::FieldSchema field;
        field.set_fieldid(id.get());
        field.set_data_type(proto::schema::DataType::Array);
        field.set_nullable(true);
        if (id == kScore) {
            field.set_name("reviews[score]");
            field.set_element_type(proto::schema::DataType::Int32);
        } else {
            field.set_name("reviews[body]");
            field.set_element_type(proto::schema::DataType::VarChar);
            field.set_element_nullable(null_elements);
            for (const char* key :
                 {"enable_match", "enable_analyzer", "__array_text_match__"}) {
                auto* param = field.add_type_params();
                param->set_key(key);
                param->set_value("true");
            }
        }
        schema->AddField(FieldMeta::ParseFrom(field));
    }
    return schema;
}

// Rows of zero to four elements, each with three words of twelve, low ranks
// common and high ranks rare.
GeneratedData
MakeRows(const SchemaPtr& schema,
         int64_t rows,
         int64_t first_id,
         bool null_elements,
         std::mt19937_64& rng) {
    std::vector<int64_t> ids(rows);
    std::iota(ids.begin(), ids.end(), first_id);
    std::vector<proto::schema::ScalarField> scores(rows), bodies(rows);
    auto valid = std::make_unique<bool[]>(rows);
    for (int64_t row = 0; row < rows; ++row) {
        valid[row] = rng() % 9 != 0;
        scores[row].mutable_int_data();
        bodies[row].mutable_string_data();
        const auto elements = valid[row] ? rng() % 5 : 0;
        for (uint64_t i = 0; i < elements; ++i) {
            std::string text;
            for (int word = 0; word < 3; ++word) {
                text += (word > 0 ? " w" : "w") +
                        std::to_string(std::min(rng() % 12, rng() % 12));
            }
            scores[row].mutable_int_data()->add_data(rng() % 3);
            bodies[row].mutable_string_data()->add_data(text);
            if (null_elements) {
                bodies[row].add_valid_data(rng() % 6 != 0);
            }
        }
    }
    auto insert = std::make_unique<InsertRecordProto>();
    insert->set_num_rows(rows);
    for (const auto id : schema->get_field_ids()) {
        const auto& meta = (*schema)[id];
        const bool nullable = meta.is_nullable();
        const void* data = ids.data();
        if (id == kScore) {
            data = scores.data();
        } else if (id == kBody) {
            data = bodies.data();
        }
        insert->mutable_fields_data()->AddAllocated(
            CreateDataArrayFrom(
                data, nullable ? valid.get() : nullptr, rows, meta)
                .release());
    }
    GeneratedData generated(std::move(insert));
    generated.schema_ = schema;
    generated.row_ids_ = ids;
    generated.timestamps_.assign(ids.begin(), ids.end());
    return generated;
}

void
Insert(SegmentGrowing& segment, const GeneratedData& data) {
    const auto rows = static_cast<int64_t>(data.row_ids_.size());
    segment.Insert(segment.PreInsert(rows),
                   rows,
                   data.row_ids_.data(),
                   data.timestamps_.data(),
                   data.SharedRaw());
}

struct Built {
    SchemaPtr schema;
    std::unique_ptr<SegmentInternalInterface> segment;
};

// A sealed segment with NULL rows, or a growing one with NULL rows and NULL
// elements whose last third the text index has not taken in yet.
Built
BuildSegment(bool sealed) {
    std::mt19937_64 rng(sealed ? 5 : 6);
    auto schema = MakeSchema(!sealed);
    if (sealed) {
        auto segment = CreateSealedWithFieldDataLoaded(
            schema, MakeRows(schema, kRows, 0, false, rng));
        segment->CreateTextIndex(kBody);
        return {schema, std::move(segment)};
    }
    ScopedSegcoreConfigRestore restore;
    SegcoreConfig::default_config().set_growing_text_commit_interval_ms(
        60 * 60 * 1000);
    auto segment = CreateGrowingSegment(schema, empty_index_meta);
    Insert(*segment, MakeRows(schema, kCovered, 0, true, rng));
    // The first pin commits; the interval keeps later rows out.
    EXPECT_EQ(segment->PinGrowingIndex(nullptr, kBody).CoveredRowEnd(),
              kCovered);
    Insert(*segment, MakeRows(schema, kRows - kCovered, kCovered, true, rng));
    EXPECT_EQ(segment->PinGrowingIndex(nullptr, kBody).CoveredRowEnd(),
              kCovered);
    return {schema, std::move(segment)};
}

expr::TypedExprPtr
ParseFilter(const Built& built, const std::string& text) {
    ScopedSchemaHandle handle(*built.schema);
    auto bytes = handle.Parse(text);
    auto plan =
        CreateRetrievePlanByExpr(built.schema, bytes.data(), bytes.size());
    auto node = plan->plan_node_->plannodes_->sources().front();
    auto* filter = dynamic_cast<plan::FilterBitsNode*>(node.get());
    AssertInfo(filter != nullptr, "{} is not a plain filter", text);
    return filter->filter();
}

struct Bits {
    std::vector<bool> value;
    std::vector<bool> valid;

    void
    Append(const VectorPtr& result) {
        auto column = std::dynamic_pointer_cast<ColumnVector>(result);
        AssertInfo(column != nullptr, "a predicate must return a column");
        TargetBitmapView values(column->GetRawData(), column->size());
        TargetBitmapView valids(column->GetValidRawData(), column->size());
        for (size_t i = 0; i < column->size(); ++i) {
            value.push_back(values[i]);
            valid.push_back(valids[i]);
        }
    }

    bool
    operator==(const Bits&) const = default;
};

// Evaluates one expression instance batch after batch: over all rows, or over
// each of `rounds` as explicit offsets.
std::vector<Bits>
Evaluate(const expr::TypedExprPtr& filter,
         const SegmentInternalInterface* segment,
         std::vector<exec::OffsetVector>* rounds,
         exec::ExprScope scope) {
    auto query = std::make_shared<exec::QueryContext>(
        DEAFULT_QUERY_ID, segment, kRows, MAX_TIMESTAMP, 0, kLevel);
    query->set_read_snapshot(segment->CaptureReadSnapshot());
    exec::ExecContext context(query.get());
    exec::ExprSet exprs({filter}, &context, false, scope);
    std::vector<Bits> out(1);
    std::vector<VectorPtr> results;
    if (rounds == nullptr) {
        exec::EvalCtx eval(&context);
        while (static_cast<int64_t>(out[0].value.size()) < kRows) {
            exprs.Eval(0, 1, true, eval, results);
            out[0].Append(results[0]);
        }
        return out;
    }
    out.resize(rounds->size());
    for (size_t i = 0; i < rounds->size(); ++i) {
        exec::EvalCtx eval(&context, &(*rounds)[i]);
        exprs.Eval(0, 1, true, eval, results);
        out[i].Append(results[0]);
    }
    return out;
}

const std::vector<std::string> kPredicates{
    R"(match_any(reviews, text_match($[body], "w1")))",
    R"(match_all(reviews, not text_match($[body], "w3 w5")))",
    R"(match_exact(reviews, text_match($[body], "w9"), threshold=0))",
    R"(match_any(reviews, phrase_match($[body], "w0 w1")))",
    R"(match_all(reviews, not phrase_match($[body], "w0 w0")))",
    // A sibling narrows the elements before the text leaf runs.
    R"(match_any(reviews, $[score] == 1 && text_match($[body], "w4")))",
    R"(match_any(reviews, $[score] == 1 || phrase_match($[body], "w1 w0", 2)))",
    R"(match_most(reviews, not ($[score] == 1 && phrase_match($[body], "w1 w0")), threshold=1))",
    R"(match_least(reviews, $[score] == 2 && text_match($[body], "w0 w1 w0", minimum_should_match=2), threshold=1))",
};

}  // namespace

class TextMatchElementCandidate : public ::testing::TestWithParam<bool> {
 protected:
    void
    SetUp() override {
        built_ = BuildSegment(GetParam());
    }

    void
    TearDown() override {
        if (!GetParam()) {
            EXPECT_EQ(
                built_.segment->PinGrowingIndex(nullptr, kBody).CoveredRowEnd(),
                kCovered);
        }
    }

    std::string
    IdIn(int count) {
        std::string in = "id in [";
        for (int i = 0; i < count; ++i) {
            in += (i > 0 ? "," : "") + std::to_string(rng_() % kRows);
        }
        return in + "]";
    }

    Built built_;
    std::mt19937_64 rng_{9};
};

INSTANTIATE_TEST_SUITE_P(GrowingAndSealed,
                         TextMatchElementCandidate,
                         ::testing::Bool());

TEST_P(TextMatchElementCandidate, SequentialBatches) {
    // Six batches, so that a leaf also starts past the first element.
    const auto previous = EXEC_EVAL_EXPR_BATCH_SIZE.exchange(512);
    auto restore =
        folly::makeGuard([&] { EXEC_EVAL_EXPR_BATCH_SIZE.store(previous); });
    const auto check = [&](const std::string& query) {
        SCOPED_TRACE(query);
        const auto filter = ParseFilter(built_, query);
        return ExpectSame([&] {
            return Evaluate(
                filter, built_.segment.get(), nullptr, exec::ExprScope::Row);
        });
    };
    for (const auto& predicate : kPredicates) {
        SCOPED_TRACE(predicate);
        check(predicate);
        // Random candidates can all fall in the uncovered tail of a growing
        // index, these rows cannot.
        const auto indexed = check("id < 20 && " + predicate);
        EXPECT_GT(indexed, 0);
        for (const int count : {2, 25, 400}) {
            const auto in = IdIn(count);
            check(in + " && " + predicate);
            check("not (" + in + " && " + predicate + ")");
            check("not (" + in + " || not " + predicate + ")");
        }
    }
}

TEST_P(TextMatchElementCandidate, BatchesThatNeedAllElements) {
    // A batch that needs all its elements comes without a mask. It must not
    // evaluate the elements of other batches.
    const auto previous = EXEC_EVAL_EXPR_BATCH_SIZE.exchange(512);
    auto restore =
        folly::makeGuard([&] { EXEC_EVAL_EXPR_BATCH_SIZE.store(previous); });
    const auto offsets = built_.segment->GetStructElementOffsets(kBody);
    const auto before = [&](int64_t row) {
        return offsets->ElementIDRangeOfRow(row).first;
    };
    for (const auto& [rows, wanted] :
         std::vector<std::pair<std::string, int64_t>>{
             {"id < 512", before(512)},
             {"id >= 700 && id < 2000", before(2000) - before(700)},
             {"id != 5", before(kRows) - before(6) + before(5)}}) {
        SCOPED_TRACE(rows);
        const auto filter = ParseFilter(
            built_,
            rows + R"( && match_any(reviews, text_match($[body], "w1")))");
        const auto evaluated = ExpectSame([&] {
            return Evaluate(
                filter, built_.segment.get(), nullptr, exec::ExprScope::Row);
        });
        EXPECT_EQ(evaluated, wanted);
    }
}

TEST_P(TextMatchElementCandidate, ConsecutiveOffsetBatches) {
    // Boost scoring evaluates one compiled filter for chunk after chunk of hits:
    // unsorted, with repeats, and going back all the time.
    const auto elements = built_.segment->GetStructElementOffsets(kBody)
                              ->ElementIDRangeOfRow(kRows)
                              .first;
    const auto rounds_below = [&](int64_t end) {
        std::vector<exec::OffsetVector> rounds(4);
        for (auto& round : rounds) {
            for (int i = 0; i < 4; ++i) {
                round.push_back(static_cast<int32_t>(rng_() % end));
            }
            round.push_back(round.front());
        }
        return rounds;
    };
    auto rows = rounds_below(kRows);
    auto ids = rounds_below(elements);
    for (const auto& predicate : kPredicates) {
        SCOPED_TRACE(predicate);
        const auto filter = ParseFilter(built_, predicate);
        ExpectSame([&] {
            return Evaluate(
                filter, built_.segment.get(), &rows, exec::ExprScope::Row);
        });
        const auto* match = dynamic_cast<const expr::MatchExpr*>(filter.get());
        ASSERT_NE(match, nullptr);
        const auto lookups = ExpectSame([&] {
            return Evaluate(match->inputs()[0],
                            built_.segment.get(),
                            &ids,
                            exec::ExprScope::Element);
        });
        // Only the first batch is looked up. A sibling predicate can drop some
        // of its elements.
        if (predicate.find("score") != std::string::npos) {
            EXPECT_GT(lookups, 0);
            EXPECT_LE(lookups, ids.front().size());
        } else {
            EXPECT_EQ(lookups, ids.front().size());
        }
    }
}

TEST_P(TextMatchElementCandidate, ElementFilter) {
    double lookups = 0;
    for (
        const char* predicate :
        {R"(text_match($[body], "w1"))",
         R"(not phrase_match($[body], "w0 w1"))",
         R"($[score] == 1 && text_match($[body], "w0 w3", minimum_should_match=2))"}) {
        // Few rows in front pass their elements as offsets, more as a mask.
        for (const int count : {5, 300}) {
            SCOPED_TRACE(std::string(predicate) + " behind " +
                         std::to_string(count) + " rows");
            ScopedSchemaHandle handle(*built_.schema);
            auto bytes = handle.Parse(
                IdIn(count) + " && element_filter(reviews, " + predicate + ")");
            auto plan = CreateRetrievePlanByExpr(
                built_.schema, bytes.data(), bytes.size());
            lookups += ExpectSame([&] {
                auto result = built_.segment->Retrieve(nullptr,
                                                       plan.get(),
                                                       MAX_TIMESTAMP,
                                                       DEFAULT_MAX_OUTPUT_SIZE,
                                                       false,
                                                       {},
                                                       kLevel,
                                                       0);
                std::vector<int64_t> found;
                for (int i = 0; i < result->offset_size(); ++i) {
                    found.push_back(result->offset(i));
                    for (const auto element :
                         result->element_indices(i).indices()) {
                        found.push_back(-1 - element);
                    }
                }
                return found;
            });
        }
    }
    EXPECT_GT(lookups, 0);
}

TEST(TextMatchElementCandidateCache, ComputesNothingForTheCache) {
    // The cache holds results of rows only. It must not make a condition on
    // elements compute the full result after the first batch.
    text_test::ExpectPassesWithCache([] {
        const auto previous = EXEC_EVAL_EXPR_BATCH_SIZE.exchange(512);
        auto restore = folly::makeGuard(
            [&] { EXEC_EVAL_EXPR_BATCH_SIZE.store(previous); });
        const auto built = BuildSegment(true);
        const auto filter = ParseFilter(
            built,
            R"(id in [1, 4, 19, 700, 1546, 2999] && match_any(reviews, text_match($[body], "w0 w1 w2", minimum_should_match=2)))");
        const auto lookups = [&] {
            return ExpectSame([&] {
                return Evaluate(
                    filter, built.segment.get(), nullptr, exec::ExprScope::Row);
            });
        };
        const auto with_cache = lookups();
        EXPECT_GT(with_cache, 0);
        exec::ExprResCacheManager::SetEnabled(false);
        EXPECT_EQ(lookups(), with_cache);
    });
}
