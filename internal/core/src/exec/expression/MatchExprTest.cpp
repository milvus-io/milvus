// Copyright (C) 2019-2020 Zilliz. All rights reserved.
//
// Licensed under the Apache License, Version 2.0 (the "License"); you may not
// use this file except in compliance with the License. You may obtain a copy of
// the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS, WITHOUT
// WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied. See the
// License for the specific language governing permissions and limitations under
// the License

#include <boost/container/vector.hpp>
#include <boost/cstdint.hpp>
#include <folly/ScopeGuard.h>
#include <gtest/gtest.h>
#include <nlohmann/json.hpp>
#include <stddef.h>
#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstdint>
#include <filesystem>
#include <functional>
#include <iostream>
#include <limits>
#include <map>
#include <memory>
#include <numeric>
#include <optional>
#include <random>
#include <set>
#include <string>
#include <thread>
#include <tuple>
#include <type_traits>
#include <unordered_map>
#include <utility>
#include <vector>

#include "common/Common.h"
#include "common/Consts.h"
#include "common/FieldMeta.h"
#include "common/IndexMeta.h"
#include "common/PrometheusClient.h"
#include "common/QueryResult.h"
#include "common/Schema.h"
#include "common/Types.h"
#include "common/Vector.h"
#include "common/protobuf_utils.h"
#include "exec/QueryContext.h"
#include "exec/expression/AlwaysTrueExpr.h"
#include "exec/expression/ConjunctExpr.h"
#include "exec/expression/EvalCtx.h"
#include "exec/expression/ExprCacheFlight.h"
#include "exec/expression/MatchExpr.h"
#include "exec/expression/LogicalUnaryExpr.h"
#include "expr/ITypeExpr.h"
#include "gtest/gtest.h"
#include "index/BitmapIndex.h"
#include "index/HybridScalarIndex.h"
#include "index/Index.h"
#include "index/IndexFactory.h"
#include "index/InvertedIndexTantivy.h"
#include "index/ScalarIndexSort.h"
#include "index/StringIndexSort.h"
#include "index/TextMatchIndex.h"
#include "knowhere/comp/index_param.h"
#include "pb/common.pb.h"
#include "pb/schema.pb.h"
#include "pb/segcore.pb.h"
#include "query/ExecPlanNodeVisitor.h"
#include "query/Plan.h"
#include "segcore/SegcoreConfig.h"
#include "segcore/SegmentGrowing.h"
#include "segcore/SegmentGrowingImpl.h"
#include "segcore/SegmentSealed.h"
#include "segcore/Types.h"
#include "segcore/Utils.h"
#include "segcore/ChunkedSegmentSealedImpl.h"
#include "storage/RemoteChunkManagerSingleton.h"
#include "segcore/segment_c.h"
#include "storage/MmapManager.h"
#include "test_utils/DataGen.h"
#include "test_utils/GenExprProto.h"
#include "test_utils/ManifestTestUtil.h"
#include "test_utils/SegcoreConfigUtils.h"
#include "test_utils/cachinglayer_test_utils.h"
#include "test_utils/storage_test_utils.h"

using namespace milvus;
using namespace milvus::query;
using namespace milvus::segcore;

class MatchExprTest : public ::testing::Test {
 protected:
    void
    SetUp() override {
        // Set batch size to 100 for testing multiple batches
        saved_batch_size_ = EXEC_EVAL_EXPR_BATCH_SIZE.load();
        EXEC_EVAL_EXPR_BATCH_SIZE.store(100);

        // Create schema with struct array sub-fields
        schema_ = std::make_shared<Schema>();
        vec_fid_ = schema_->AddDebugField(
            "vec", DataType::VECTOR_FLOAT, 4, knowhere::metric::L2);
        int64_fid_ = schema_->AddDebugField("id", DataType::INT64);
        schema_->set_primary_field_id(int64_fid_);

        sub_str_fid_ = schema_->AddDebugArrayField(
            "struct_array[sub_str]", DataType::VARCHAR, false);
        sub_int_fid_ = schema_->AddDebugArrayField(
            "struct_array[sub_int]", DataType::INT32, false);

        // Generate test data
        GenerateTestData();

        // Create and populate segment
        seg_ = CreateGrowingSegment(schema_, empty_index_meta);
        seg_->PreInsert(N_);
        seg_->Insert(
            0, N_, row_ids_.data(), timestamps_.data(), insert_data_.get());
    }

    void
    TearDown() override {
        // Restore original batch size
        EXEC_EVAL_EXPR_BATCH_SIZE.store(saved_batch_size_);
    }

    void
    GenerateTestData() {
        std::default_random_engine rng(42);
        std::vector<std::string> str_choices = {"aaa", "bbb", "ccc"};
        std::uniform_int_distribution<> str_dist(0, 2);
        std::uniform_int_distribution<> int_dist(50, 150);

        insert_data_ = std::make_unique<InsertRecordProto>();

        // Generate vector field
        std::vector<float> vec_data(N_ * 4);
        std::normal_distribution<float> vec_dist(0, 1);
        for (auto& v : vec_data) {
            v = vec_dist(rng);
        }
        auto vec_array = CreateDataArrayFrom(
            vec_data.data(), nullptr, N_, schema_->operator[](vec_fid_));
        insert_data_->mutable_fields_data()->AddAllocated(vec_array.release());

        // Generate id field
        std::vector<int64_t> id_data(N_);
        for (size_t i = 0; i < N_; ++i) {
            id_data[i] = i;
        }
        auto id_array = CreateDataArrayFrom(
            id_data.data(), nullptr, N_, schema_->operator[](int64_fid_));
        insert_data_->mutable_fields_data()->AddAllocated(id_array.release());

        // Generate struct_array[sub_str]
        sub_str_data_.resize(N_);
        for (size_t i = 0; i < N_; ++i) {
            for (int j = 0; j < array_len_; ++j) {
                sub_str_data_[i].mutable_string_data()->add_data(
                    str_choices[str_dist(rng)]);
            }
        }
        auto sub_str_array =
            CreateDataArrayFrom(sub_str_data_.data(),
                                nullptr,
                                N_,
                                schema_->operator[](sub_str_fid_));
        insert_data_->mutable_fields_data()->AddAllocated(
            sub_str_array.release());

        // Generate struct_array[sub_int]
        sub_int_data_.resize(N_);
        for (size_t i = 0; i < N_; ++i) {
            for (int j = 0; j < array_len_; ++j) {
                sub_int_data_[i].mutable_int_data()->add_data(int_dist(rng));
            }
        }
        auto sub_int_array =
            CreateDataArrayFrom(sub_int_data_.data(),
                                nullptr,
                                N_,
                                schema_->operator[](sub_int_fid_));
        insert_data_->mutable_fields_data()->AddAllocated(
            sub_int_array.release());

        insert_data_->set_num_rows(N_);

        // Generate row_ids and timestamps
        row_ids_.resize(N_);
        timestamps_.resize(N_);
        for (size_t i = 0; i < N_; ++i) {
            row_ids_[i] = i;
            timestamps_[i] = i;
        }
    }

    // Count elements matching: sub_str == "aaa" && sub_int > 100
    int
    CountMatchingElements(int64_t row_idx) const {
        int count = 0;
        const auto& str_field = sub_str_data_[row_idx];
        const auto& int_field = sub_int_data_[row_idx];
        for (int j = 0; j < array_len_; ++j) {
            bool str_match = (str_field.string_data().data(j) == "aaa");
            bool int_match = (int_field.int_data().data(j) > 100);
            if (str_match && int_match) {
                ++count;
            }
        }
        return count;
    }

    // Create filter expression with specified match type and count
    std::string
    CreateFilterExpr(const std::string& match_type, int64_t count) {
        // match_type is like "MatchAny", "MatchAll", "MatchLeast", "MatchMost", "MatchExact"
        // Convert to expression format: match_any, match_all, match_least, match_most, match_exact
        std::string predicate = R"($[sub_str] == "aaa" && $[sub_int] > 100)";

        if (match_type == "MatchAny") {
            return "match_any(struct_array, " + predicate + ")";
        } else if (match_type == "MatchAll") {
            return "match_all(struct_array, " + predicate + ")";
        } else if (match_type == "MatchLeast") {
            return "match_least(struct_array, " + predicate +
                   ", threshold=" + std::to_string(count) + ")";
        } else if (match_type == "MatchMost") {
            return "match_most(struct_array, " + predicate +
                   ", threshold=" + std::to_string(count) + ")";
        } else if (match_type == "MatchExact") {
            return "match_exact(struct_array, " + predicate +
                   ", threshold=" + std::to_string(count) + ")";
        }
        return "";
    }

    // Execute search and return results
    std::unique_ptr<SearchResult>
    ExecuteSearch(const std::string& filter_expr) {
        ScopedSchemaHandle schema_handle(*schema_);
        auto plan_str =
            schema_handle.ParseSearch(filter_expr,          // expression
                                      "vec",                // vector field name
                                      10,                   // topK
                                      "L2",                 // metric_type
                                      R"({"nprobe": 10})",  // search_params
                                      3                     // round_decimal
            );
        auto plan =
            CreateSearchPlanByExpr(schema_, plan_str.data(), plan_str.size());
        EXPECT_NE(plan, nullptr);

        auto num_queries = 1;
        auto ph_group_raw = CreatePlaceholderGroup(num_queries, 4, 1024);
        auto ph_group =
            ParsePlaceholderGroup(plan.get(), ph_group_raw.SerializeAsString());

        return seg_->Search(plan.get(), ph_group.get(), 1L << 63);
    }

    // Verify results based on match type
    using VerifyFunc = std::function<bool(
        int match_count, int element_count, int64_t threshold)>;

    void
    VerifyResults(const SearchResult* result,
                  const std::string& match_type_name,
                  int64_t threshold,
                  VerifyFunc verify_func) {
        std::cout << "=== " << match_type_name << " Results ===" << std::endl;
        std::cout << "total_nq: " << result->total_nq_ << std::endl;
        std::cout << "unity_topK: " << result->unity_topK_ << std::endl;
        std::cout << "num_results: " << result->seg_offsets_.size()
                  << std::endl;

        for (int64_t i = 0; i < result->total_nq_; ++i) {
            std::cout << "Query " << i << ":" << std::endl;
            for (int64_t k = 0; k < result->unity_topK_; ++k) {
                int64_t idx = i * result->unity_topK_ + k;
                auto offset = result->seg_offsets_[idx];
                auto distance = result->distances_[idx];

                std::cout << "  [" << k << "] offset=" << offset
                          << ", distance=" << distance;

                if (offset >= 0 && offset < static_cast<int64_t>(N_)) {
                    // Print sub_str array
                    std::cout << ", sub_str=[";
                    const auto& str_field = sub_str_data_[offset];
                    for (int j = 0; j < str_field.string_data().data_size();
                         ++j) {
                        if (j > 0)
                            std::cout << ",";
                        std::cout << str_field.string_data().data(j);
                    }
                    std::cout << "]";

                    // Print sub_int array
                    std::cout << ", sub_int=[";
                    const auto& int_field = sub_int_data_[offset];
                    for (int j = 0; j < int_field.int_data().data_size(); ++j) {
                        if (j > 0)
                            std::cout << ",";
                        std::cout << int_field.int_data().data(j);
                    }
                    std::cout << "]";

                    // Print match_count and verify
                    int match_count = CountMatchingElements(offset);
                    bool expected =
                        verify_func(match_count, array_len_, threshold);
                    std::cout << ", match_count=" << match_count;

                    EXPECT_TRUE(expected)
                        << match_type_name << " failed for row " << offset
                        << ": match_count=" << match_count
                        << ", element_count=" << array_len_
                        << ", threshold=" << threshold;
                }
                std::cout << std::endl;
            }
        }
        std::cout << "==============================" << std::endl;
    }

    // Member variables
    std::shared_ptr<Schema> schema_;
    FieldId vec_fid_;
    FieldId int64_fid_;
    FieldId sub_str_fid_;
    FieldId sub_int_fid_;

    std::unique_ptr<InsertRecordProto> insert_data_;
    std::vector<milvus::proto::schema::ScalarField> sub_str_data_;
    std::vector<milvus::proto::schema::ScalarField> sub_int_data_;
    std::vector<idx_t> row_ids_;
    std::vector<Timestamp> timestamps_;

    SegmentGrowingPtr seg_;

    static constexpr size_t N_ = 1000;
    static constexpr int array_len_ = 5;
    int64_t saved_batch_size_{0};
};

TEST_F(MatchExprTest, MatchAny) {
    auto filter_expr = CreateFilterExpr("MatchAny", 0);
    auto result = ExecuteSearch(filter_expr);

    VerifyResults(
        result.get(),
        "MatchAny",
        0,
        [](int match_count, int /*element_count*/, int64_t /*threshold*/) {
            // MatchAny: at least one element matches
            return match_count > 0;
        });
}

TEST_F(MatchExprTest, MatchAll) {
    auto filter_expr = CreateFilterExpr("MatchAll", 0);
    auto result = ExecuteSearch(filter_expr);

    VerifyResults(
        result.get(),
        "MatchAll",
        0,
        [](int match_count, int element_count, int64_t /*threshold*/) {
            // MatchAll: all elements must match
            return match_count == element_count;
        });
}

TEST_F(MatchExprTest, MatchLeast) {
    const int64_t threshold = 3;
    auto filter_expr = CreateFilterExpr("MatchLeast", threshold);
    auto result = ExecuteSearch(filter_expr);

    VerifyResults(
        result.get(),
        "MatchLeast(3)",
        threshold,
        [](int match_count, int /*element_count*/, int64_t threshold) {
            // MatchLeast: at least N elements match
            return match_count >= threshold;
        });
}

TEST_F(MatchExprTest, MatchMost) {
    const int64_t threshold = 2;
    auto filter_expr = CreateFilterExpr("MatchMost", threshold);
    auto result = ExecuteSearch(filter_expr);

    VerifyResults(
        result.get(),
        "MatchMost(2)",
        threshold,
        [](int match_count, int /*element_count*/, int64_t threshold) {
            // MatchMost: at most N elements match
            return match_count <= threshold;
        });
}

TEST_F(MatchExprTest, MatchExact) {
    const int64_t threshold = 2;
    auto filter_expr = CreateFilterExpr("MatchExact", threshold);
    auto result = ExecuteSearch(filter_expr);

    VerifyResults(
        result.get(),
        "MatchExact(2)",
        threshold,
        [](int match_count, int /*element_count*/, int64_t threshold) {
            // MatchExact: exactly N elements match
            return match_count == threshold;
        });
}

// Edge case: MatchLeast with threshold = 1 (equivalent to MatchAny)
TEST_F(MatchExprTest, MatchLeastOne) {
    const int64_t threshold = 1;
    auto filter_expr = CreateFilterExpr("MatchLeast", threshold);
    auto result = ExecuteSearch(filter_expr);

    VerifyResults(
        result.get(),
        "MatchLeast(1)",
        threshold,
        [](int match_count, int /*element_count*/, int64_t threshold) {
            return match_count >= threshold;
        });
}

// Edge case: MatchMost with threshold = 0 (no elements should match)
TEST_F(MatchExprTest, MatchMostZero) {
    const int64_t threshold = 0;
    auto filter_expr = CreateFilterExpr("MatchMost", threshold);
    auto result = ExecuteSearch(filter_expr);

    VerifyResults(
        result.get(),
        "MatchMost(0)",
        threshold,
        [](int match_count, int /*element_count*/, int64_t threshold) {
            return match_count <= threshold;
        });
}

// Edge case: MatchExact with threshold = 0 (no elements should match)
TEST_F(MatchExprTest, MatchExactZero) {
    const int64_t threshold = 0;
    auto filter_expr = CreateFilterExpr("MatchExact", threshold);
    auto result = ExecuteSearch(filter_expr);

    VerifyResults(
        result.get(),
        "MatchExact(0)",
        threshold,
        [](int match_count, int /*element_count*/, int64_t threshold) {
            return match_count == threshold;
        });
}

TEST_F(MatchExprTest, ElementFilterConstantRangePredicates) {
    ScopedSchemaHandle handle(*schema_);
    for (bool constant : {false, true}) {
        for (bool offset_mode : {false, true}) {
            const auto expression =
                std::string(offset_mode ? "id == 0 && " : "") +
                "element_filter(struct_array, " + (constant ? "not (" : "(") +
                "$[sub_int] > 5 && $[sub_int] < 3))";
            SCOPED_TRACE(expression);
            const auto bytes = handle.Parse(expression);
            proto::plan::PlanNode node;
            ASSERT_TRUE(node.ParseFromArray(bytes.data(), bytes.size()));
            const auto& predicate = node.query().predicates();
            ASSERT_TRUE(predicate.has_element_filter_expr());
            const auto& element =
                predicate.element_filter_expr().element_expr();
            if (constant) {
                ASSERT_TRUE(element.has_always_true_expr());
            } else {
                ASSERT_TRUE(element.has_unary_expr());
                ASSERT_EQ(element.unary_expr().op(),
                          proto::plan::UnaryExpr::Not);
                ASSERT_TRUE(
                    element.unary_expr().child().has_always_true_expr());
            }

            auto plan =
                CreateRetrievePlanByExpr(schema_, bytes.data(), bytes.size());
            auto result = seg_->Retrieve(nullptr,
                                         plan.get(),
                                         MAX_TIMESTAMP,
                                         DEFAULT_MAX_OUTPUT_SIZE,
                                         false);
            ASSERT_NE(result, nullptr);
            const int64_t expected_rows = constant ? (offset_mode ? 1 : N_) : 0;
            ASSERT_EQ(result->offset_size(), expected_rows);
            for (int64_t row = 0; row < expected_rows; ++row) {
                EXPECT_EQ(result->offset(row), row);
                ASSERT_EQ(result->element_indices(row).indices_size(),
                          array_len_);
                for (int j = 0; j < array_len_; ++j) {
                    EXPECT_EQ(result->element_indices(row).indices(j), j);
                }
            }
        }
    }
}

namespace {

class FixedBitmapExpr : public exec::Expr {
 public:
    FixedBitmapExpr(TargetBitmap data, TargetBitmap valid)
        : Expr(DataType::BOOL, {}, "FixedBitmapExpr", nullptr),
          data_(std::move(data)),
          valid_(std::move(valid)) {
    }

    void
    Eval(exec::EvalCtx&, VectorPtr& result) override {
        result = std::make_shared<ColumnVector>(data_.clone(), valid_.clone());
    }

    std::string
    ToString() const override {
        return "FixedBitmapExpr";
    }

    std::optional<expr::ColumnInfo>
    GetColumnInfo() const override {
        return std::nullopt;
    }

 private:
    TargetBitmap data_;
    TargetBitmap valid_;
};

bool
MatchSingleRowReference(int64_t bitset_start,
                        int64_t row_elem_count,
                        const TargetBitmap& match_bitmap,
                        const TargetBitmap& valid_bitmap,
                        expr::MatchType match_type,
                        int64_t threshold) {
    int64_t hit_count = 0;
    for (int64_t i = 0; i < row_elem_count; ++i) {
        const auto bit = bitset_start + i;
        // An UNKNOWN element is a miss.
        if (match_bitmap[bit] && valid_bitmap[bit]) {
            ++hit_count;
        } else if (match_type == expr::MatchType::MatchAll) {
            return false;
        }
    }

    switch (match_type) {
        case expr::MatchType::MatchAny:
            return hit_count > 0;
        case expr::MatchType::MatchAll:
            return true;
        case expr::MatchType::MatchLeast:
            return hit_count >= threshold;
        case expr::MatchType::MatchMost:
            return hit_count <= threshold;
        case expr::MatchType::MatchExact:
            return hit_count == threshold;
        default:
            return false;
    }
}

}  // namespace

TEST(MatchExprWordFoldTest, OffsetRowsMatchPerBitReference) {
    const std::vector<int64_t> row_lengths = {0, 1, 63, 64, 65, 200};
    const int64_t row_count = row_lengths.size();

    auto schema = std::make_shared<Schema>();
    auto int64_fid = schema->AddDebugField("id", DataType::INT64);
    schema->set_primary_field_id(int64_fid);
    auto sub_int_fid = schema->AddDebugArrayField(
        "struct_array[sub_int]", DataType::INT32, false);

    auto insert_data = std::make_unique<InsertRecordProto>();
    std::vector<int64_t> ids(row_count);
    std::vector<idx_t> row_ids(row_count);
    std::vector<Timestamp> timestamps(row_count);
    std::vector<milvus::proto::schema::ScalarField> sub_int_data(row_count);
    for (int64_t row = 0; row < row_count; ++row) {
        ids[row] = row;
        row_ids[row] = row;
        timestamps[row] = row;
        for (int64_t i = 0; i < row_lengths[row]; ++i) {
            sub_int_data[row].mutable_int_data()->add_data(i);
        }
    }

    auto id_array = CreateDataArrayFrom(
        ids.data(), nullptr, row_count, schema->operator[](int64_fid));
    insert_data->mutable_fields_data()->AddAllocated(id_array.release());
    auto sub_int_array = CreateDataArrayFrom(sub_int_data.data(),
                                             nullptr,
                                             row_count,
                                             schema->operator[](sub_int_fid));
    insert_data->mutable_fields_data()->AddAllocated(sub_int_array.release());
    insert_data->set_num_rows(row_count);

    auto segment = CreateGrowingSegment(schema, empty_index_meta);
    const auto reserved_offset = segment->PreInsert(row_count);
    segment->Insert(reserved_offset,
                    row_count,
                    row_ids.data(),
                    timestamps.data(),
                    insert_data.get());

    exec::OffsetVector offsets = {1, 3, 4, 5, 0, 2};
    std::vector<int64_t> bitset_starts(offsets.size() + 1, 0);
    for (size_t i = 0; i < offsets.size(); ++i) {
        bitset_starts[i + 1] = bitset_starts[i] + row_lengths[offsets[i]];
    }
    const int64_t elem_count = bitset_starts.back();

    TargetBitmap boundary_matches(elem_count, false);
    TargetBitmap boundary_valid(elem_count, true);
    TargetBitmap random_matches(elem_count, false);
    TargetBitmap random_valid(elem_count, true);
    std::mt19937 random(0x51390);
    std::bernoulli_distribution random_match(0.5);
    std::bernoulli_distribution random_is_valid(0.75);
    for (size_t output_row = 0; output_row < offsets.size(); ++output_row) {
        const auto row_length = row_lengths[offsets[output_row]];
        for (int64_t i = 0; i < row_length; ++i) {
            const auto bit = bitset_starts[output_row] + i;
            const bool local_boundary = i == 0 || i + 1 == row_length ||
                                        i == 62 || i == 63 || i == 64 ||
                                        i == 199;
            const bool word_boundary = bit % 64 == 0 || bit % 64 == 63;
            boundary_matches[bit] = local_boundary || word_boundary;
            boundary_valid[bit] =
                !((local_boundary && output_row % 2 == 0) || bit % 17 == 0);
            random_matches[bit] = random_match(random);
            random_valid[bit] = random_is_valid(random);
        }
    }

    struct BitmapCase {
        std::string name;
        TargetBitmap matches;
        TargetBitmap valid;
    };
    std::vector<BitmapCase> bitmap_cases;
    bitmap_cases.push_back({"all-match/all-valid",
                            TargetBitmap(elem_count, true),
                            TargetBitmap(elem_count, true)});
    bitmap_cases.push_back({"no-match/all-valid",
                            TargetBitmap(elem_count, false),
                            TargetBitmap(elem_count, true)});
    bitmap_cases.push_back({"boundary/all-valid",
                            boundary_matches.clone(),
                            TargetBitmap(elem_count, true)});
    bitmap_cases.push_back({"boundary/mixed-valid",
                            boundary_matches.clone(),
                            boundary_valid.clone()});
    bitmap_cases.push_back({"random/all-valid",
                            random_matches.clone(),
                            TargetBitmap(elem_count, true)});
    bitmap_cases.push_back(
        {"random/mixed-valid", random_matches.clone(), random_valid.clone()});

    const std::vector<expr::MatchType> match_types = {
        expr::MatchType::MatchAny,
        expr::MatchType::MatchAll,
        expr::MatchType::MatchLeast,
        expr::MatchType::MatchMost,
        expr::MatchType::MatchExact,
    };
    const std::vector<int64_t> thresholds = {
        0, 1, 2, 62, 63, 64, 65, 66, 199, 200, 201};

    exec::QueryContext query_context(
        "match_word_fold_test", segment.get(), row_count, MAX_TIMESTAMP);
    exec::ExecContext exec_context(&query_context);
    for (const auto& bitmap_case : bitmap_cases) {
        for (const auto match_type : match_types) {
            for (const auto threshold : thresholds) {
                SCOPED_TRACE(::testing::Message()
                             << "bitmap=" << bitmap_case.name << ", type="
                             << proto::plan::MatchType_Name(match_type)
                             << ", threshold=" << threshold);

                auto child = std::make_shared<FixedBitmapExpr>(
                    bitmap_case.matches.clone(), bitmap_case.valid.clone());
                std::vector<std::shared_ptr<exec::Expr>> inputs = {child};
                auto logical_expr =
                    std::make_shared<expr::MatchExpr>("struct_array",
                                                      match_type,
                                                      threshold,
                                                      expr::TypedExprPtr{});
                exec::PhyMatchFilterExpr physical_expr(inputs,
                                                       logical_expr,
                                                       "PhyMatchFilterExpr",
                                                       nullptr,
                                                       segment.get(),
                                                       row_count,
                                                       row_count);
                exec::EvalCtx eval_context(&exec_context);
                eval_context.set_offset_input(&offsets);

                VectorPtr result;
                physical_expr.Eval(eval_context, result);
                auto output = std::dynamic_pointer_cast<ColumnVector>(result);
                ASSERT_NE(output, nullptr);
                ASSERT_EQ(output->size(), offsets.size());
                TargetBitmapView output_data(output->GetRawData(),
                                             output->size());
                TargetBitmapView output_valid(output->GetValidRawData(),
                                              output->size());
                for (size_t output_row = 0; output_row < offsets.size();
                     ++output_row) {
                    const bool expected = MatchSingleRowReference(
                        bitset_starts[output_row],
                        row_lengths[offsets[output_row]],
                        bitmap_case.matches,
                        bitmap_case.valid,
                        match_type,
                        threshold);
                    EXPECT_EQ(output_data[output_row], expected)
                        << "output_row=" << output_row
                        << ", source_row=" << offsets[output_row]
                        << ", row_length=" << row_lengths[offsets[output_row]];
                    EXPECT_TRUE(output_valid[output_row]);
                }
            }
        }
    }
}

namespace {

// Observe work at the MATCH boundary as well as the final row values. Element
// UNKNOWNs deliberately include set data bits: only data & validity is a hit.
class RecordingMatchElementExpr : public exec::Expr {
 public:
    RecordingMatchElementExpr(const std::vector<int64_t>& starts,
                              const TargetBitmap& data,
                              const TargetBitmap& valid,
                              int64_t batch_size)
        : Expr(DataType::BOOL, {}, "RecordingMatchElementExpr", nullptr),
          starts_(starts),
          data_(data),
          valid_(valid),
          batch_size_(batch_size) {
    }

    void
    Eval(exec::EvalCtx& context, VectorPtr& result) override {
        exec::OffsetVector elements;
        if (auto* input = context.get_offset_input()) {
            elements = *input;
        } else {
            const auto end_row =
                std::min<int64_t>(row_ + batch_size_, starts_.size() - 1);
            for (auto i = starts_[row_]; i < starts_[end_row]; ++i) {
                elements.push_back(i);
            }
            row_ = end_row;
        }
        offset_calls.push_back(context.get_offset_input() != nullptr);
        exec::OffsetVector active;
        const auto mask = context.get_bitmap_input();
        for (size_t i = 0; i < elements.size(); ++i) {
            if (mask.empty() || mask[i]) {
                active.push_back(elements[i]);
            }
        }
        calls.push_back(std::move(active));
        TargetBitmap data(elements.size(), false);
        TargetBitmap valid(elements.size(), true);
        for (size_t i = 0; i < elements.size(); ++i) {
            if (!mask.empty() && !mask[i]) {
                continue;
            }
            data[i] = data_[elements[i]];
            valid[i] = valid_[elements[i]];
        }
        result =
            std::make_shared<ColumnVector>(std::move(data), std::move(valid));
    }

    void
    MoveCursor() override {
        ++moves;
        row_ = std::min<int64_t>(row_ + batch_size_, starts_.size() - 1);
    }

    bool
    CanUseOffsetsForSequentialBatch() override {
        return SupportOffsetInput();
    }

    void
    AdvanceSequentialBatch() override {
        MoveCursor();
    }

    std::vector<exec::OffsetVector> calls;
    std::vector<bool> offset_calls;
    int moves = 0;

 private:
    const std::vector<int64_t>& starts_;
    const TargetBitmap& data_;
    const TargetBitmap& valid_;
    int64_t batch_size_;
    int64_t row_ = 0;
};

// Models an index-only/sequential predicate: evaluating it or waiting for
// its prefetch when selected rows have no elements is observable wasted work.
class IndexLikeMatchElementExpr : public RecordingMatchElementExpr {
 public:
    using RecordingMatchElementExpr::RecordingMatchElementExpr;
    bool
    CanUseOffsetsForSequentialBatch() override {
        return false;
    }
    void
    WaitPrefetch() override {
        ++waits;
    }
    int waits = 0;
};

class MatchExprCandidateTest : public ::testing::TestWithParam<bool> {
 protected:
    void
    SetUp() override {
        saved_batch_size_ = EXEC_EVAL_EXPR_BATCH_SIZE.exchange(2);
        schema_ = std::make_shared<Schema>();
        const auto pk = schema_->AddDebugField("id", DataType::INT64);
        schema_->set_primary_field_id(pk);
        const auto sub = schema_->AddDebugArrayField(
            "struct_array[sub_int]", DataType::INT32, true);
        const std::vector<int64_t> lengths = {
            2, 0, 65, 1, 0, 2, 0, 4, 0, 2, 2, 0, 1};
        bool row_valid[kRows];
        std::vector<int64_t> ids(kRows);
        std::vector<proto::schema::ScalarField> arrays(kRows);
        starts_ = {0};
        for (int64_t row = 0; row < kRows; ++row) {
            ids[row] = row;
            row_valid[row] = RowValid(row);
            for (int64_t i = 0; i < lengths[row]; ++i) {
                arrays[row].mutable_int_data()->add_data(starts_.back() + i);
            }
            starts_.push_back(starts_.back() + lengths[row]);
        }
        data_ = TargetBitmap(starts_.back(), false);
        valid_ = TargetBitmap(starts_.back(), true);
        for (int64_t i = 0; i < starts_.back(); ++i) {
            data_[i] = i % 3 != 1;
            valid_[i] = i % 5 != 2;
        }
        auto insert = std::make_unique<InsertRecordProto>();
        auto id_data =
            CreateDataArrayFrom(ids.data(), nullptr, kRows, (*schema_)[pk]);
        insert->mutable_fields_data()->AddAllocated(id_data.release());
        auto array_data = CreateDataArrayFrom(
            arrays.data(), row_valid, kRows, (*schema_)[sub]);
        insert->mutable_fields_data()->AddAllocated(array_data.release());
        insert->set_num_rows(kRows);
        generated_.schema_ = schema_;
        generated_.raw_ = insert.release();
        for (int64_t row = 0; row < kRows; ++row) {
            generated_.row_ids_.push_back(row);
            generated_.timestamps_.push_back(row);
        }
        if (GetParam()) {
            segment_ = CreateSealedWithFieldDataLoaded(schema_, generated_);
        } else {
            auto growing = CreateGrowingSegment(schema_, empty_index_meta);
            growing->PreInsert(kRows);
            growing->Insert(0,
                            kRows,
                            generated_.row_ids_.data(),
                            generated_.timestamps_.data(),
                            generated_.raw_);
            segment_ = std::move(growing);
        }
    }

    void
    TearDown() override {
        EXEC_EVAL_EXPR_BATCH_SIZE.store(saved_batch_size_);
    }

    static bool
    RowValid(int64_t row) {
        return row != 6 && row != 11;
    }

    std::shared_ptr<exec::PhyMatchFilterExpr>
    MakeMatch(expr::MatchType type,
              int64_t threshold,
              int64_t batch_size,
              std::shared_ptr<RecordingMatchElementExpr>& child) {
        child = std::make_shared<RecordingMatchElementExpr>(
            starts_, data_, valid_, batch_size);
        auto logical = std::make_shared<expr::MatchExpr>(
            "struct_array", type, threshold, expr::TypedExprPtr{});
        return std::make_shared<exec::PhyMatchFilterExpr>(
            std::vector<std::shared_ptr<exec::Expr>>{child},
            logical,
            "candidate_match",
            nullptr,
            segment_.get(),
            kRows,
            batch_size);
    }

    exec::OffsetVector
    Elements(const exec::OffsetVector& rows) {
        exec::OffsetVector elements;
        for (auto row : rows) {
            for (auto i = starts_[row]; i < starts_[row + 1]; ++i) {
                elements.push_back(i);
            }
        }
        return elements;
    }

    void
    Check(const VectorPtr& result,
          const exec::OffsetVector& rows,
          const TargetBitmap& candidates,
          expr::MatchType type,
          int64_t threshold) {
        auto output = std::dynamic_pointer_cast<ColumnVector>(result);
        ASSERT_NE(output, nullptr);
        ASSERT_EQ(output->size(), rows.size());
        TargetBitmapView data(output->GetRawData(), output->size());
        TargetBitmapView valid(output->GetValidRawData(), output->size());
        for (size_t i = 0; i < rows.size(); ++i) {
            EXPECT_EQ(valid[i], RowValid(rows[i]));
            if (!candidates.empty() && !candidates[i]) {
                continue;
            }
            const bool expected =
                RowValid(rows[i]) &&
                MatchSingleRowReference(starts_[rows[i]],
                                        starts_[rows[i] + 1] - starts_[rows[i]],
                                        data_,
                                        valid_,
                                        type,
                                        threshold);
            EXPECT_EQ(data[i], expected)
                << "position=" << i << ", row=" << rows[i];
        }
    }

    static constexpr int64_t kRows = 13;
    const std::vector<expr::MatchType> types_ = {expr::MatchType::MatchAny,
                                                 expr::MatchType::MatchAll,
                                                 expr::MatchType::MatchLeast,
                                                 expr::MatchType::MatchMost,
                                                 expr::MatchType::MatchExact};
    std::shared_ptr<Schema> schema_;
    GeneratedData generated_;
    std::unique_ptr<SegmentInternalInterface> segment_;
    std::vector<int64_t> starts_;
    TargetBitmap data_;
    TargetBitmap valid_;
    int64_t saved_batch_size_;
};

TEST_P(MatchExprCandidateTest, ConstantPredicatesSkipElementEvaluation) {
    exec::QueryContext query(
        "constant_match", segment_.get(), kRows, MAX_TIMESTAMP);
    exec::ExecContext exec(&query);
    for (bool value : {false, true}) {
        expr::TypedExprPtr predicate = std::make_shared<expr::AlwaysTrueExpr>();
        if (!value) {
            predicate = std::make_shared<expr::LogicalUnaryExpr>(
                expr::LogicalUnaryExpr::OpType::LogicalNot, predicate);
        }
        data_ = TargetBitmap(starts_.back(), value);
        valid_.set();
        for (auto type : types_) {
            for (int threshold : {0, 1, 2}) {
                auto child = std::make_shared<IndexLikeMatchElementExpr>(
                    starts_, data_, valid_, 5);
                auto logical = std::make_shared<expr::MatchExpr>(
                    "struct_array", type, threshold, predicate);
                exec::PhyMatchFilterExpr match({child},
                                               logical,
                                               "constant_match",
                                               nullptr,
                                               segment_.get(),
                                               kRows,
                                               5);
                exec::EvalCtx ctx(&exec);
                exec::OffsetVector offsets{6, 2, 1, 2, 0};
                ctx.set_offset_input(&offsets);
                TargetBitmap mask(offsets.size(), true);
                mask[1] = false;
                ctx.set_bitmap_input(mask.clone());
                VectorPtr output;
                match.Eval(ctx, output);
                Check(output, offsets, mask, type, threshold);
                EXPECT_FALSE(bool(TargetBitmapView(
                    std::static_pointer_cast<ColumnVector>(output)
                        ->GetRawData(),
                    offsets.size())[1]));
                ctx.set_offset_input(nullptr);
                ctx.set_bitmap_input(TargetBitmap{});
                for (int64_t start = 0; start < kRows; start += 5) {
                    exec::OffsetVector rows(
                        std::min<int64_t>(5, kRows - start));
                    std::iota(rows.begin(), rows.end(), start);
                    match.Eval(ctx, output);
                    Check(output, rows, {}, type, threshold);
                }
                match.Eval(ctx, output);
                EXPECT_EQ(output, nullptr);
                EXPECT_TRUE(child->calls.empty());
                EXPECT_EQ(child->waits, 0);
            }
        }
    }
}

TEST_P(MatchExprCandidateTest, OuterNotPreservesNullParentsOnZeroHits) {
    ScopedSchemaHandle handle(*schema_);
    auto bytes = handle.Parse(
        "not match_any(struct_array, $[sub_int] == 2 && $[sub_int] == 3)");
    auto plan = CreateRetrievePlanByExpr(schema_, bytes.data(), bytes.size());
    auto node = plan->plan_node_->plannodes_->sources().front();
    exec::OffsetVector rows{6, 2, 1, 11, 0, 6};
    auto output = test::gen_filter_res(
        node.get(), segment_.get(), kRows, MAX_TIMESTAMP, &rows);
    ASSERT_EQ(output->size(), rows.size());
    TargetBitmapView hits(output->GetRawData(), output->size());
    TargetBitmapView valid(output->GetValidRawData(), output->size());
    for (size_t i = 0; i < rows.size(); ++i) {
        EXPECT_EQ(bool(valid[i]), RowValid(rows[i]));
        if (valid[i])
            EXPECT_TRUE(hits[i]);
    }
}

TEST_P(MatchExprCandidateTest, SequentialEmptySkippedAndDenseBatches) {
    for (auto type : types_) {
        for (int64_t threshold : {0, 1, 2, 4}) {
            SCOPED_TRACE(::testing::Message() << "type=" << int(type)
                                              << ", threshold=" << threshold);
            std::shared_ptr<RecordingMatchElementExpr> child;
            auto match = MakeMatch(type, threshold, 2, child);
            exec::QueryContext query(
                "candidates", segment_.get(), kRows, MAX_TIMESTAMP);
            exec::ExecContext exec(&query);
            exec::EvalCtx ctx(&exec);
            for (int64_t start = 0; start < kRows; start += 2) {
                if (start == 4) {
                    // A whole batch can be skipped after sparse evaluation.
                    match->MoveCursor();
                    continue;
                }
                const auto size = std::min<int64_t>(2, kRows - start);
                TargetBitmap candidates;
                if (start == 2 || start == 8) {
                    candidates = TargetBitmap(size, false);
                    candidates[start == 2 ? 1 : 0] = true;
                } else if (start == 6) {
                    candidates = TargetBitmap(size, false);
                } else if (start == 10) {
                    candidates = TargetBitmap(size, true);
                }
                ctx.set_bitmap_input(candidates.clone());
                exec::OffsetVector rows;
                exec::OffsetVector active_rows;
                for (int64_t i = 0; i < size; ++i) {
                    rows.push_back(start + i);
                    if (candidates.empty() || candidates[i]) {
                        active_rows.push_back(start + i);
                    }
                }
                const auto expected_elements = Elements(active_rows);
                const auto call_count = child->calls.size();
                VectorPtr result;
                match->Eval(ctx, result);
                Check(result, rows, candidates, type, threshold);
                EXPECT_EQ(child->calls.size(),
                          call_count + !expected_elements.empty());
                if (!expected_elements.empty()) {
                    EXPECT_EQ(child->calls.back(), expected_elements);
                }
                EXPECT_TRUE(candidates == ctx.get_bitmap_input());
            }
            // These two-row batches exceed the row-selectivity cutoff even
            // when their selected elements are sparse.
            EXPECT_EQ(child->moves, 3);
            ASSERT_EQ(child->offset_calls.size(), 4);
            EXPECT_EQ(child->offset_calls,
                      (std::vector<bool>{false, false, false, false}));
            VectorPtr exhausted;
            match->Eval(ctx, exhausted);
            EXPECT_EQ(exhausted, nullptr);
        }
    }
}

TEST_P(MatchExprCandidateTest, EmptyCandidatesSkipIndexEvaluationAndPrefetch) {
    for (auto type : types_) {
        for (int threshold : {0, 1, 2, 4}) {
            auto child = std::make_shared<IndexLikeMatchElementExpr>(
                starts_, data_, valid_, 6);
            auto logical = std::make_shared<expr::MatchExpr>(
                "struct_array", type, threshold, expr::TypedExprPtr{});
            exec::PhyMatchFilterExpr match({child},
                                           logical,
                                           "empty_candidates",
                                           nullptr,
                                           segment_.get(),
                                           kRows,
                                           6);
            exec::QueryContext query(
                "empty_candidates", segment_.get(), kRows, MAX_TIMESTAMP);
            exec::ExecContext exec(&query);
            exec::EvalCtx ctx(&exec);
            for (int64_t start : {0, 6, 12}) {
                const auto count = std::min<int64_t>(6, kRows - start);
                TargetBitmap mask(count, false);
                if (start == 0) {
                    mask[1] = mask[4] = true;
                }
                if (start == 6) {
                    mask[0] = mask[2] = mask[5] = true;
                }  // NULL / empty
                if (start == 12)
                    mask.set();
                ctx.set_bitmap_input(mask.view());
                VectorPtr result;
                match.Eval(ctx, result);
                exec::OffsetVector rows;
                for (int64_t i = 0; i < count; ++i) rows.push_back(start + i);
                Check(result, rows, mask, type, threshold);
                EXPECT_EQ(child->calls.size(), start == 12 ? 1 : 0);
                EXPECT_EQ(child->waits, 0);
            }
            EXPECT_EQ(child->moves, 2);
        }
    }
}

TEST_P(MatchExprCandidateTest,
       DenseCandidateRowsStaySequentialDespiteSparseElements) {
    for (bool select_long_row : {false, true}) {
        std::shared_ptr<RecordingMatchElementExpr> child;
        auto match = MakeMatch(expr::MatchType::MatchAny, 0, 2, child);
        match
            ->MoveCursor();  // Start at rows 2 and 3: 65 elements and 1 element.
        exec::QueryContext query(
            "element_selectivity", segment_.get(), kRows, MAX_TIMESTAMP);
        exec::ExecContext exec(&query);
        exec::EvalCtx ctx(&exec);
        TargetBitmap mask(2, false);
        mask[select_long_row ? 0 : 1] = true;
        ctx.set_bitmap_input(mask.view());
        VectorPtr result;
        match->Eval(ctx, result);
        Check(result,
              exec::OffsetVector{2, 3},
              mask,
              expr::MatchType::MatchAny,
              0);
        ASSERT_EQ(child->offset_calls.size(), 1);
        EXPECT_FALSE(child->offset_calls.back());
        ctx.clear_bitmap_input();
        match->Eval(ctx, result);
        Check(result,
              exec::OffsetVector{4, 5},
              TargetBitmap{},
              expr::MatchType::MatchAny,
              0);
        ASSERT_EQ(child->offset_calls.size(), 2);
        EXPECT_FALSE(child->offset_calls.back());
    }
}

TEST_P(MatchExprCandidateTest,
       OffsetMaskUsesInputPositionsAndPreservesDuplicates) {
    exec::OffsetVector rows = {12, 2, 0, 2, 6, 8, 9, 3};
    for (auto type : types_) {
        for (int64_t threshold : {0, 1, 2, 4}) {
            for (int mask_case = 0; mask_case < 6; ++mask_case) {
                TargetBitmap candidates;
                if (mask_case != 0) {
                    candidates = TargetBitmap(rows.size(), mask_case == 1);
                    for (size_t i = 0; i < rows.size(); ++i) {
                        if (mask_case == 3) {
                            candidates[i] = i != 0 && i != 2 && i != 6;
                        } else if (mask_case == 4) {
                            candidates[i] = rows[i] == 8;  // valid empty row
                        } else if (mask_case == 5) {
                            candidates[i] = rows[i] == 6;  // NULL parent
                        }
                    }
                }
                std::shared_ptr<RecordingMatchElementExpr> child;
                auto match = MakeMatch(type, threshold, 2, child);
                exec::QueryContext query(
                    "offset_candidates", segment_.get(), kRows, MAX_TIMESTAMP);
                exec::ExecContext exec(&query);
                exec::EvalCtx ctx(&exec);
                ctx.set_offset_input(&rows);
                ctx.set_bitmap_input(candidates.clone());
                exec::OffsetVector active_rows;
                for (size_t i = 0; i < rows.size(); ++i) {
                    if (candidates.empty() || candidates[i]) {
                        active_rows.push_back(rows[i]);
                    }
                }
                const auto expected = Elements(active_rows);
                VectorPtr result;
                match->Eval(ctx, result);
                Check(result, rows, candidates, type, threshold);
                ASSERT_EQ(child->calls.size(), expected.empty() ? 0 : 1);
                if (!expected.empty()) {
                    EXPECT_EQ(child->calls.back(), expected);
                }
                EXPECT_EQ(ctx.get_offset_input(), &rows);
                EXPECT_TRUE(candidates == ctx.get_bitmap_input());
            }
        }
    }
}

TEST_P(MatchExprCandidateTest, AndOrPropagateCandidatesIncludingUnknown) {
    for (bool is_and : {true, false}) {
        for (bool offset_mode : {false, true}) {
            for (auto type : types_) {
                std::shared_ptr<RecordingMatchElementExpr> child;
                auto match = MakeMatch(type, 1, 4, child);
                // TRUE, FALSE, UNKNOWN(data=1), UNKNOWN(data=0).
                TargetBitmap parent_data(4, false);
                parent_data[0] = parent_data[2] = true;
                TargetBitmap parent_valid(4, true);
                parent_valid[2] = parent_valid[3] = false;
                auto parent = std::make_shared<FixedBitmapExpr>(
                    parent_data.clone(), parent_valid.clone());
                exec::PhyConjunctFilterExpr conjunction(
                    {parent, match}, is_and, nullptr);
                exec::QueryContext query("conjunct_candidates",
                                         segment_.get(),
                                         kRows,
                                         MAX_TIMESTAMP);
                exec::ExecContext exec(&query);
                exec::EvalCtx ctx(&exec);
                exec::OffsetVector rows = offset_mode
                                              ? exec::OffsetVector{12, 2, 10, 0}
                                              : exec::OffsetVector{0, 1, 2, 3};
                if (offset_mode) {
                    ctx.set_offset_input(&rows);
                }
                TargetBitmap inherited(4, true);
                inherited[1] = false;
                ctx.set_bitmap_input(inherited.clone());
                exec::OffsetVector active_rows;
                for (size_t i = 0; i < rows.size(); ++i) {
                    const bool active =
                        is_and ? (parent_data[i] || !parent_valid[i])
                               : !(parent_data[i] && parent_valid[i]);
                    if (inherited[i] && active) {
                        active_rows.push_back(rows[i]);
                    }
                }
                VectorPtr result;
                conjunction.Eval(ctx, result);
                ASSERT_EQ(child->calls.size(), 1);
                EXPECT_EQ(child->calls.back(), Elements(active_rows));
                EXPECT_TRUE(inherited == ctx.get_bitmap_input());
                auto output = std::dynamic_pointer_cast<ColumnVector>(result);
                ASSERT_NE(output, nullptr);
                TargetBitmapView data(output->GetRawData(), 4);
                TargetBitmapView valid(output->GetValidRawData(), 4);
                for (size_t i = 0; i < rows.size(); ++i) {
                    if (!inherited[i]) {
                        continue;
                    }
                    const bool hit = MatchSingleRowReference(
                        starts_[rows[i]],
                        starts_[rows[i] + 1] - starts_[rows[i]],
                        data_,
                        valid_,
                        type,
                        1);
                    const bool p_true = parent_valid[i] && parent_data[i];
                    const bool p_false = parent_valid[i] && !parent_data[i];
                    const bool expected_true =
                        is_and ? (p_true && hit) : (p_true || hit);
                    const bool expected_false =
                        is_and ? (p_false || !hit) : (p_false && !hit);
                    EXPECT_EQ(valid[i], expected_true || expected_false);
                    if (valid[i]) {
                        EXPECT_EQ(data[i], expected_true);
                    }
                }
            }
        }
    }
}

TEST_P(MatchExprCandidateTest,
       ShortCircuitThenDenseKeepsAllLeafCursorsAligned) {
    ScopedSchemaHandle handle(*schema_);
    // The masked batch contains only row 3 (one of 66 elements). Its first
    // element term is FALSE, so the second leaf can be short-circuited.
    // The following dense batch must still start both leaves at parent row 4.
    const auto bytes = handle.Parse(
        "id != 2 && match_any(struct_array, $[sub_int] != 67 && $[sub_int] >= "
        "0)");
    auto plan = CreateRetrievePlanByExpr(schema_, bytes.data(), bytes.size());
    auto result = segment_->Retrieve(
        nullptr, plan.get(), MAX_TIMESTAMP, DEFAULT_MAX_OUTPUT_SIZE, false);
    ASSERT_NE(result, nullptr);
    std::vector<int64_t> expected;
    for (int64_t row = 0; row < kRows; ++row) {
        if (RowValid(row) && row != 2 && row != 3 &&
            starts_[row] < starts_[row + 1]) {
            expected.push_back(row);
        }
    }
    EXPECT_EQ(
        std::vector<int64_t>(result->offset().begin(), result->offset().end()),
        expected);
}

TEST_P(MatchExprCandidateTest, RealElementPredicatesThroughAndOrAndNot) {
    const std::vector<std::pair<std::string, expr::MatchType>> quantifiers = {
        {"match_any", expr::MatchType::MatchAny},
        {"match_all", expr::MatchType::MatchAll},
        {"match_least", expr::MatchType::MatchLeast},
        {"match_most", expr::MatchType::MatchMost},
        {"match_exact", expr::MatchType::MatchExact}};
    TargetBitmap hits(starts_.back(), false);
    TargetBitmap valid(starts_.back(), true);
    for (int64_t i = 0; i < starts_.back(); ++i) {
        hits[i] = i >= 10 && i < 15;
    }
    ScopedSchemaHandle handle(*schema_);
    for (const auto& [name, type] : quantifiers) {
        const bool counted = type != expr::MatchType::MatchAny &&
                             type != expr::MatchType::MatchAll;
        const auto predicate =
            name + "(struct_array, $[sub_int] >= 10 && $[sub_int] < 15" +
            (counted ? ", threshold=1)" : ")");
        for (bool is_and : {true, false}) {
            for (bool negate : {false, true}) {
                auto expression = "id in [0, 3, 8, 10, 12]" +
                                  std::string(is_and ? " && " : " || ") +
                                  predicate;
                if (negate) {
                    expression = "not (" + expression + ")";
                }
                SCOPED_TRACE(expression);
                const auto bytes = handle.Parse(expression);
                auto plan = CreateRetrievePlanByExpr(
                    schema_, bytes.data(), bytes.size());
                ASSERT_NE(plan, nullptr);
                auto expected = [&](int64_t row) {
                    const bool parent = row == 0 || row == 3 || row == 8 ||
                                        row == 10 || row == 12;
                    const bool match =
                        RowValid(row) &&
                        MatchSingleRowReference(starts_[row],
                                                starts_[row + 1] - starts_[row],
                                                hits,
                                                valid,
                                                type,
                                                1);
                    const bool definite_true =
                        is_and ? (parent && match) : (parent || match);
                    const bool definite_false =
                        is_and ? (!parent || (RowValid(row) && !match))
                               : (!parent && RowValid(row) && !match);
                    return negate ? definite_false : definite_true;
                };
                std::vector<int64_t> expected_rows;
                for (int64_t row = 0; row < kRows; ++row) {
                    if (expected(row)) {
                        expected_rows.push_back(row);
                    }
                }
                auto result = segment_->Retrieve(nullptr,
                                                 plan.get(),
                                                 MAX_TIMESTAMP,
                                                 DEFAULT_MAX_OUTPUT_SIZE,
                                                 false);
                ASSERT_NE(result, nullptr);
                EXPECT_EQ(std::vector<int64_t>(result->offset().begin(),
                                               result->offset().end()),
                          expected_rows);

                // Exercise compiled element leaves with non-monotonic input,
                // duplicate row IDs, and an offset-position candidate bitmap.
                exec::OffsetVector offsets = {12, 2, 0, 2, 6, 8, 9, 3};
                const auto& sources = plan->plan_node_->plannodes_->sources();
                ASSERT_EQ(sources.size(), 1);
                auto output = test::gen_filter_res(sources.front().get(),
                                                   segment_.get(),
                                                   kRows,
                                                   MAX_TIMESTAMP,
                                                   &offsets);
                ASSERT_NE(output, nullptr);
                ASSERT_EQ(output->size(), offsets.size());
                TargetBitmapView data(output->GetRawData(), output->size());
                TargetBitmapView validity(output->GetValidRawData(),
                                          output->size());
                for (size_t i = 0; i < offsets.size(); ++i) {
                    EXPECT_EQ(bool(data[i] && validity[i]),
                              expected(offsets[i]));
                }
            }
        }
    }
}

TEST_P(MatchExprCandidateTest,
       ElementFilterFullModeHonorsParentsAcrossBatches) {
    ScopedSchemaHandle handle(*schema_);
    const auto bytes = handle.Parse(
        "id in [2, 3, 8, 10, 12] && "
        "element_filter(struct_array, $[sub_int] >= 0 && $[sub_int] < 15)");
    auto plan = CreateRetrievePlanByExpr(schema_, bytes.data(), bytes.size());
    ASSERT_NE(plan, nullptr);
    auto result = segment_->Retrieve(
        nullptr, plan.get(), MAX_TIMESTAMP, DEFAULT_MAX_OUTPUT_SIZE, false);
    ASSERT_NE(result, nullptr);
    ASSERT_TRUE(result->element_level());
    std::vector<int64_t> expected_rows;
    for (int64_t row : {2, 3, 8, 10, 12}) {
        if (starts_[row] < starts_[row + 1] && starts_[row] < 15) {
            expected_rows.push_back(row);
        }
    }
    ASSERT_EQ(result->offset_size(), expected_rows.size());
    for (size_t i = 0; i < expected_rows.size(); ++i) {
        const auto row = expected_rows[i];
        EXPECT_EQ(result->offset(i), row);
        const auto count =
            std::min<int64_t>(starts_[row + 1], 15) - starts_[row];
        ASSERT_EQ(result->element_indices(i).indices_size(), count);
        for (int64_t j = 0; j < count; ++j) {
            EXPECT_EQ(result->element_indices(i).indices(j), j);
        }
    }
}

TEST_P(MatchExprCandidateTest, ElementFilterConstantPredicates) {
    ScopedSchemaHandle handle(*schema_);
    for (int64_t batch_size : {1, 2, 5, 20}) {
        EXEC_EVAL_EXPR_BATCH_SIZE.store(batch_size);
        for (bool constant : {false, true}) {
            for (bool select_all : {false, true}) {
                const auto expression =
                    std::string(select_all ? ""
                                           : "id in [2, 3, 8, 10, 12] && ") +
                    "element_filter(struct_array, $[sub_int] >= 0)";
                SCOPED_TRACE(::testing::Message()
                             << "constant=" << constant
                             << ", expression=" << expression);
                const auto bytes = handle.Parse(expression);
                proto::plan::PlanNode node;
                ASSERT_TRUE(node.ParseFromArray(bytes.data(), bytes.size()));
                auto* filter = node.mutable_query()
                                   ->mutable_predicates()
                                   ->mutable_element_filter_expr();
                ASSERT_EQ(filter->struct_name(), "struct_array");
                // Exercise constant plans independently of nullable-field folding.
                auto* element = filter->mutable_element_expr();
                element->Clear();
                if (constant) {
                    element->mutable_always_true_expr();
                } else {
                    auto* negation = element->mutable_unary_expr();
                    negation->set_op(proto::plan::UnaryExpr::Not);
                    negation->mutable_child()->mutable_always_true_expr();
                }
                const auto serialized = node.SerializeAsString();
                auto plan = CreateRetrievePlanByExpr(
                    schema_, serialized.data(), serialized.size());
                auto result = segment_->Retrieve(nullptr,
                                                 plan.get(),
                                                 MAX_TIMESTAMP,
                                                 DEFAULT_MAX_OUTPUT_SIZE,
                                                 false);
                ASSERT_NE(result, nullptr);
                std::vector<int64_t> expected_rows;
                for (int64_t row = 0; row < kRows; ++row) {
                    const bool selected = select_all || row == 2 || row == 3 ||
                                          row == 8 || row == 10 || row == 12;
                    if (constant && selected &&
                        starts_[row] < starts_[row + 1]) {
                        expected_rows.push_back(row);
                    }
                }
                ASSERT_EQ(result->offset_size(), expected_rows.size());
                for (size_t i = 0; i < expected_rows.size(); ++i) {
                    const auto row = expected_rows[i];
                    EXPECT_EQ(result->offset(i), row);
                    const auto count = starts_[row + 1] - starts_[row];
                    ASSERT_EQ(result->element_indices(i).indices_size(), count);
                    for (int64_t j = 0; j < count; ++j) {
                        EXPECT_EQ(result->element_indices(i).indices(j), j);
                    }
                }
            }
        }
    }
}

class ElementFilterTTLTest : public ::testing::TestWithParam<bool> {
 protected:
    void
    SetUp() override {
        saved_batch_size_ = EXEC_EVAL_EXPR_BATCH_SIZE.exchange(2);
        schema_ = std::make_shared<Schema>();
        auto pk = schema_->AddDebugField("id", DataType::INT64);
        auto ttl = schema_->AddDebugField("ttl", DataType::TIMESTAMPTZ, true);
        auto value = schema_->AddDebugArrayField(
            "struct_array[value]", DataType::INT32, false);
        auto vec = schema_->AddDebugVectorArrayField("struct_array[vec]",
                                                     DataType::VECTOR_FLOAT,
                                                     4,
                                                     knowhere::metric::L2);
        schema_->set_primary_field_id(pk);
        schema_->set_ttl_field_id(ttl);
        auto insert = std::make_unique<InsertRecordProto>();
        insert->set_num_rows(lengths_.size());
        auto* ids = insert->add_fields_data();
        ids->set_field_id(pk.get());
        ids->set_type(proto::schema::Int64);
        auto* ttls = insert->add_fields_data();
        ttls->set_field_id(ttl.get());
        ttls->set_type(proto::schema::Timestamptz);
        auto* values = insert->add_fields_data();
        values->set_field_id(value.get());
        values->set_type(proto::schema::Array);
        auto* arrays = values->mutable_scalars()->mutable_array_data();
        arrays->set_element_type(proto::schema::Int32);
        auto* vectors = insert->add_fields_data();
        vectors->set_field_id(vec.get());
        vectors->set_type(proto::schema::ArrayOfVector);
        vectors->mutable_vectors()->set_dim(4);
        auto* vector_arrays =
            vectors->mutable_vectors()->mutable_vector_array();
        vector_arrays->set_dim(4);
        vector_arrays->set_element_type(proto::schema::FloatVector);
        for (size_t row = 0; row < lengths_.size(); ++row) {
            ids->mutable_scalars()->mutable_long_data()->add_data(row);
            ttls->mutable_scalars()->add_valid_data(row != 3 && row != 4);
            ttls->mutable_scalars()->mutable_timestamptz_data()->add_data(
                row < 2 ? kNow + 1 : (row == 5 ? kNow : kNow - 1));
            auto* array = arrays->add_data()->mutable_int_data();
            auto* vector = vector_arrays->add_data();
            vector->set_dim(4);
            vector->mutable_float_vector();
            for (int i = 0; i < lengths_[row]; ++i) {
                array->add_data(i);
                for (int dim = 0; dim < 4; ++dim) {
                    vector->mutable_float_vector()->add_data(row + i);
                }
            }
            generated_.row_ids_.push_back(row);
            generated_.timestamps_.push_back(row);
        }
        generated_.schema_ = schema_;
        generated_.raw_ = insert.release();
        if (GetParam()) {
            segment_ = CreateSealedWithFieldDataLoaded(schema_, generated_);
        } else {
            auto growing = CreateGrowingSegment(schema_, empty_index_meta);
            growing->PreInsert(lengths_.size());
            growing->Insert(0,
                            lengths_.size(),
                            generated_.row_ids_.data(),
                            generated_.timestamps_.data(),
                            generated_.raw_);
            segment_ = std::move(growing);
        }
    }

    void
    TearDown() override {
        EXEC_EVAL_EXPR_BATCH_SIZE.store(saved_batch_size_);
    }

    static constexpr int64_t kNow = 2000;
    const std::vector<int64_t> lengths_ = {1, 2, 3, 1, 0, 2};
    std::shared_ptr<Schema> schema_;
    GeneratedData generated_;
    std::unique_ptr<SegmentInternalInterface> segment_;
    int64_t saved_batch_size_;
};

TEST_P(ElementFilterTTLTest, RetrieveFiltersRowsBeforeElements) {
    ScopedSchemaHandle handle(*schema_);
    for (int64_t batch_size : {1, 2, 4, 20}) {
        EXEC_EVAL_EXPR_BATCH_SIZE.store(batch_size);
        for (bool row_predicate : {false, true}) {
            for (int element_predicate : {0, 1, 2}) {
                SCOPED_TRACE(::testing::Message()
                             << batch_size << ", " << row_predicate << ", "
                             << element_predicate);
                const auto bytes = handle.Parse(
                    std::string(row_predicate ? "id != 1 && " : "") +
                    "element_filter(struct_array, $[value] >= 1)");
                proto::plan::PlanNode node;
                ASSERT_TRUE(node.ParseFromArray(bytes.data(), bytes.size()));
                if (element_predicate != 2) {
                    auto* element = node.mutable_query()
                                        ->mutable_predicates()
                                        ->mutable_element_filter_expr()
                                        ->mutable_element_expr();
                    element->Clear();
                    if (element_predicate == 1) {
                        element->mutable_always_true_expr();
                    } else {
                        auto* negation = element->mutable_unary_expr();
                        negation->set_op(proto::plan::UnaryExpr::Not);
                        negation->mutable_child()->mutable_always_true_expr();
                    }
                }
                const auto serialized = node.SerializeAsString();
                auto plan = CreateRetrievePlanByExpr(
                    schema_, serialized.data(), serialized.size());
                auto result = segment_->Retrieve(nullptr,
                                                 plan.get(),
                                                 MAX_TIMESTAMP,
                                                 DEFAULT_MAX_OUTPUT_SIZE,
                                                 false,
                                                 folly::CancellationToken(),
                                                 0,
                                                 0,
                                                 kNow);
                std::vector<int64_t> expected;
                for (int64_t row : {0, 1, 3}) {
                    if ((!row_predicate || row != 1) &&
                        (element_predicate == 1 ||
                         (element_predicate == 2 && lengths_[row] > 1))) {
                        expected.push_back(row);
                    }
                }
                ASSERT_EQ(result->offset_size(), expected.size());
                for (size_t i = 0; i < expected.size(); ++i) {
                    const auto row = expected[i];
                    EXPECT_EQ(result->offset(i), row);
                    const int first = element_predicate == 2 ? 1 : 0;
                    ASSERT_EQ(result->element_indices(i).indices_size(),
                              lengths_[row] - first);
                    for (int j = first; j < lengths_[row]; ++j) {
                        EXPECT_EQ(result->element_indices(i).indices(j - first),
                                  j);
                    }
                }
            }
        }
    }
}

TEST_P(ElementFilterTTLTest, SearchFiltersRowsBeforeElements) {
    ScopedSchemaHandle handle(*schema_);
    for (const std::string hints : {"", "iterative_filter"}) {
        for (bool row_predicate : {false, true}) {
            SCOPED_TRACE(hints + std::to_string(row_predicate));
            auto bytes = handle.ParseSearch(
                std::string(row_predicate ? "id != 1 && " : "") +
                    "element_filter(struct_array, $[value] >= 0)",
                "struct_array[vec]",
                10,
                knowhere::metric::L2,
                "{}",
                -1,
                hints);
            auto plan =
                CreateSearchPlanByExpr(schema_, bytes.data(), bytes.size());
            ASSERT_EQ(plan->plan_node_->search_info_.iterative_filter_execution,
                      !hints.empty());
            auto raw = CreatePlaceholderGroup(1, 4, 42, true);
            auto placeholders =
                ParsePlaceholderGroup(plan.get(), raw.SerializeAsString());
            auto result = segment_->Search(plan.get(),
                                           placeholders.get(),
                                           MAX_TIMESTAMP,
                                           folly::CancellationToken(),
                                           0,
                                           0,
                                           kNow);
            std::multiset<int64_t> rows;
            for (auto row : result->seg_offsets_) {
                if (row != INVALID_SEG_OFFSET)
                    rows.insert(row);
            }
            EXPECT_EQ(rows,
                      row_predicate ? (std::multiset<int64_t>{0, 3})
                                    : (std::multiset<int64_t>{0, 1, 1, 3}));
        }
    }
}

TEST_P(ElementFilterTTLTest, MatchRetainsRowTTLFiltering) {
    ScopedSchemaHandle handle(*schema_);
    const auto bytes = handle.Parse("match_any(struct_array, $[value] >= 0)");
    auto plan = CreateRetrievePlanByExpr(schema_, bytes.data(), bytes.size());
    auto result = segment_->Retrieve(nullptr,
                                     plan.get(),
                                     MAX_TIMESTAMP,
                                     DEFAULT_MAX_OUTPUT_SIZE,
                                     false,
                                     folly::CancellationToken(),
                                     0,
                                     0,
                                     kNow);
    ASSERT_EQ(result->offset_size(), 3);
    EXPECT_EQ(result->offset(0), 0);
    EXPECT_EQ(result->offset(1), 1);
    EXPECT_EQ(result->offset(2), 3);
}

INSTANTIATE_TEST_SUITE_P(GrowingAndSealed,
                         ElementFilterTTLTest,
                         ::testing::Bool());

TEST_P(MatchExprCandidateTest, QueryBatchSizeSurvivesDefaultUpdate) {
    EXEC_EVAL_EXPR_BATCH_SIZE.store(1);
    exec::QueryContext query(
        "batch_snapshot", segment_.get(), 2, MAX_TIMESTAMP);
    const auto row_batch_size = query.query_config()->get_expr_batch_size();
    ASSERT_EQ(row_batch_size, 1);
    EXEC_EVAL_EXPR_BATCH_SIZE.store(2);
    exec::ExecContext exec(&query);
    exec::ExprSet expressions({std::make_shared<expr::AlwaysTrueExpr>()},
                              &exec);
    exec::EvalCtx ctx(&exec);
    ctx.set_input_batch_size(row_batch_size);
    std::vector<VectorPtr> results;
    for (int row = 0; row < 2; ++row) {
        expressions.Eval(ctx, results);
        auto output = std::dynamic_pointer_cast<ColumnVector>(results[0]);
        ASSERT_NE(output, nullptr) << "row=" << row;
        EXPECT_EQ(output->size(), 1);
    }
    expressions.Eval(ctx, results);
    EXPECT_EQ(results[0], nullptr);
    EXPECT_EQ(query.query_config()->get_expr_batch_size(), 1);
    EXPECT_EQ(exec::QueryConfig().get_expr_batch_size(), 2);
    auto explicit_config = std::make_shared<exec::QueryConfig>(
        std::unordered_map<std::string, std::string>{
            {exec::QueryConfig::kExprEvalBatchSize, "3"}});
    EXEC_EVAL_EXPR_BATCH_SIZE.store(4);
    EXPECT_EQ(explicit_config->get_expr_batch_size(), 3);
}

class RecordingBitmapInputExpr : public exec::Expr {
 public:
    explicit RecordingBitmapInputExpr(int64_t size)
        : Expr(DataType::BOOL, {}, "RecordingBitmapInputExpr", nullptr),
          size_(size) {
    }
    void
    Eval(exec::EvalCtx& context, VectorPtr& result) override {
        masks.push_back(TargetBitmap(context.get_bitmap_input()));
        result = std::make_shared<ColumnVector>(TargetBitmap(size_, false),
                                                TargetBitmap(size_, true));
    }
    void
    MoveCursor() override {
        ++moves;
    }
    std::vector<TargetBitmap> masks;
    int moves = 0;

 private:
    int64_t size_;
};

TEST_P(MatchExprCandidateTest, ElementNullRejectionStopsAtInnerNot) {
    auto make_not = [](std::shared_ptr<exec::Expr> child) {
        auto logical = std::make_shared<expr::LogicalUnaryExpr>(
            expr::LogicalUnaryExpr::OpType::LogicalNot,
            std::make_shared<expr::AlwaysTrueExpr>());
        return std::make_shared<exec::PhyLogicalUnaryExpr>(
            std::vector<std::shared_ptr<exec::Expr>>{std::move(child)},
            logical,
            "test_not",
            nullptr);
    };
    for (auto type : types_) {
        for (bool inner_not : {false, true}) {
            for (bool outer_not : {false, true}) {
                TargetBitmap data(2, true);
                TargetBitmap valid(2, true);
                valid[0] = false;  // UNKNOWN with a set data bit, then TRUE.
                auto first = std::make_shared<FixedBitmapExpr>(
                    std::move(data), std::move(valid));
                auto later = std::make_shared<RecordingBitmapInputExpr>(2);
                auto conjunction =
                    std::make_shared<exec::PhyConjunctFilterExpr>(
                        std::vector<std::shared_ptr<exec::Expr>>{first, later},
                        true,
                        nullptr);
                std::shared_ptr<exec::Expr> element = conjunction;
                if (inner_not)
                    element = make_not(element);
                auto logical = std::make_shared<expr::MatchExpr>(
                    "struct_array", type, 1, expr::TypedExprPtr{});
                std::shared_ptr<exec::Expr> root =
                    std::make_shared<exec::PhyMatchFilterExpr>(
                        std::vector<std::shared_ptr<exec::Expr>>{element},
                        logical,
                        "null_rejecting_match",
                        nullptr,
                        segment_.get(),
                        kRows,
                        2);
                if (outer_not)
                    root = make_not(root);
                EXPECT_EQ(conjunction->IsNullRejecting(), !inner_not);
                exec::QueryContext query("match_null_rejection",
                                         segment_.get(),
                                         kRows,
                                         MAX_TIMESTAMP);
                exec::ExecContext exec(&query);
                exec::EvalCtx ctx(&exec);
                VectorPtr result;
                root->Eval(ctx, result);
                ASSERT_EQ(later->masks.size(), 1);
                ASSERT_EQ(later->masks[0].size(), 2);
                EXPECT_EQ(later->masks[0][0], inner_not);
                EXPECT_TRUE(later->masks[0][1]);
                auto output = std::dynamic_pointer_cast<ColumnVector>(result);
                ASSERT_NE(output, nullptr);
                TargetBitmapView values(output->GetRawData(), 2);
                TargetBitmapView validity(output->GetValidRawData(), 2);
                TargetBitmap expected_data(2, inner_not);
                TargetBitmap expected_valid(2, true);
                for (int row = 0; row < 2; ++row) {
                    // NOT(UNKNOWN AND FALSE) is TRUE. The NOT inside MATCH
                    // must therefore retain strict three-valued evaluation.
                    bool expected = MatchSingleRowReference(0,
                                                            row == 0 ? 2 : 0,
                                                            expected_data,
                                                            expected_valid,
                                                            type,
                                                            1);
                    EXPECT_EQ(values[row], outer_not ? !expected : expected);
                    EXPECT_TRUE(validity[row]);
                }
            }
        }
    }
}

TEST_P(MatchExprCandidateTest, AllUnknownElementsSkipLaterAndTerms) {
    for (bool unknown_data : {false, true}) {
        auto first = std::make_shared<FixedBitmapExpr>(
            TargetBitmap(2, unknown_data), TargetBitmap(2, false));
        auto later = std::make_shared<RecordingBitmapInputExpr>(2);
        auto conjunction = std::make_shared<exec::PhyConjunctFilterExpr>(
            std::vector<std::shared_ptr<exec::Expr>>{first, later},
            true,
            nullptr);
        auto logical = std::make_shared<expr::MatchExpr>(
            "struct_array", expr::MatchType::MatchAny, 0, expr::TypedExprPtr{});
        exec::PhyMatchFilterExpr match({conjunction},
                                       logical,
                                       "unknown_match",
                                       nullptr,
                                       segment_.get(),
                                       kRows,
                                       2);
        exec::QueryContext query(
            "unknown_match", segment_.get(), kRows, MAX_TIMESTAMP);
        exec::ExecContext exec(&query);
        exec::EvalCtx ctx(&exec);
        VectorPtr result;
        match.Eval(ctx, result);
        EXPECT_TRUE(later->masks.empty());
        EXPECT_EQ(later->moves, 1);
        auto output = std::dynamic_pointer_cast<ColumnVector>(result);
        ASSERT_NE(output, nullptr);
        EXPECT_TRUE(TargetBitmapView(output->GetRawData(), 2).none());
        EXPECT_TRUE(TargetBitmapView(output->GetValidRawData(), 2).all());
    }
}

class SequentialOnlyMatchElementExpr : public RecordingMatchElementExpr {
 public:
    using RecordingMatchElementExpr::RecordingMatchElementExpr;
    bool
    SupportOffsetInput() override {
        return false;
    }
    void
    Eval(exec::EvalCtx& context, VectorPtr& result) override {
        EXPECT_EQ(context.get_offset_input(), nullptr);
        masks.push_back(TargetBitmap(context.get_bitmap_input()));
        RecordingMatchElementExpr::Eval(context, result);
        if (!context.get_bitmap_input().empty()) {
            auto column = std::dynamic_pointer_cast<ColumnVector>(result);
            ASSERT_NE(column, nullptr);
            ASSERT_EQ(context.get_bitmap_input().size(), column->size());
            TargetBitmapView data(column->GetRawData(), column->size());
            data.inplace_and(context.get_bitmap_input(), column->size());
        }
    }
    std::vector<TargetBitmap> masks;
};

TEST_P(MatchExprCandidateTest, SequentialOnlyChildReceivesElementCandidates) {
    auto child = std::make_shared<SequentialOnlyMatchElementExpr>(
        starts_, data_, valid_, 2);
    auto logical = std::make_shared<expr::MatchExpr>(
        "struct_array", expr::MatchType::MatchAny, 0, expr::TypedExprPtr{});
    exec::PhyMatchFilterExpr match({child},
                                   logical,
                                   "sequential_only_match",
                                   nullptr,
                                   segment_.get(),
                                   kRows,
                                   2);
    exec::QueryContext query(
        "sequential_only", segment_.get(), kRows, MAX_TIMESTAMP);
    exec::ExecContext exec(&query);
    exec::EvalCtx context(&exec);
    for (int64_t start = 0; start < kRows; start += 2) {
        if (start == 4) {
            match.MoveCursor();
            continue;
        }
        const auto count = std::min<int64_t>(2, kRows - start);
        TargetBitmap candidates(count, start != 6);
        if (start == 0 || start == 10) {
            candidates[0] = false;  // Only an empty/NULL parent is active.
        }
        if (start == 2)
            candidates[1] = false;
        context.set_bitmap_input(candidates.clone());
        const auto calls = child->calls.size();
        VectorPtr result;
        match.Eval(context, result);
        exec::OffsetVector rows;
        for (int64_t i = 0; i < count; ++i) rows.push_back(start + i);
        Check(result, rows, candidates, expr::MatchType::MatchAny, 0);
        int64_t selected_elements = 0;
        for (int64_t i = 0; i < count; ++i) {
            if (candidates[i])
                selected_elements +=
                    starts_[start + i + 1] - starts_[start + i];
        }
        if (selected_elements > 0) {
            ASSERT_EQ(child->calls.size(), calls + 1);
            const auto& mask = child->masks.back();
            if (!candidates.all()) {
                ASSERT_EQ(mask.size(), starts_[start + count] - starts_[start]);
                for (int64_t row = start; row < start + count; ++row) {
                    for (auto element = starts_[row];
                         element < starts_[row + 1];
                         ++element) {
                        EXPECT_EQ(mask[element - starts_[start]],
                                  candidates[row - start]);
                    }
                }
            } else
                EXPECT_TRUE(mask.empty());
        } else {
            EXPECT_EQ(child->calls.size(), calls);
        }
    }
    EXPECT_EQ(child->moves, 4);
}

TEST(MatchExprRouting, BothRowAndElementSelectivityGateSparseBatches) {
    constexpr int64_t batch_rows = 40;
    constexpr int64_t row_count = 6 * batch_rows;
    const auto saved_batch_size =
        EXEC_EVAL_EXPR_BATCH_SIZE.exchange(batch_rows);
    auto batch_guard = folly::makeGuard([saved_batch_size] {
        EXEC_EVAL_EXPR_BATCH_SIZE.store(saved_batch_size);
    });
    auto schema = std::make_shared<Schema>();
    const auto pk = schema->AddDebugField("id", DataType::INT64);
    schema->set_primary_field_id(pk);
    const auto field = schema->AddDebugArrayField(
        "struct_array[sub_int]", DataType::INT32, false);
    std::vector<int64_t> ids(row_count);
    std::iota(ids.begin(), ids.end(), 0);
    std::vector<proto::schema::ScalarField> arrays(row_count);
    std::vector<int64_t> starts{0};
    for (int64_t row = 0; row < row_count; ++row) {
        const auto length = row % batch_rows == 0 ? 3000 : 1;
        for (int64_t i = 0; i < length; ++i) {
            arrays[row].mutable_int_data()->add_data(starts.back() + i);
        }
        starts.push_back(starts.back() + length);
    }
    auto insert = std::make_unique<InsertRecordProto>();
    auto id_data =
        CreateDataArrayFrom(ids.data(), nullptr, row_count, (*schema)[pk]);
    insert->mutable_fields_data()->AddAllocated(id_data.release());
    auto array_data = CreateDataArrayFrom(
        arrays.data(), nullptr, row_count, (*schema)[field]);
    insert->mutable_fields_data()->AddAllocated(array_data.release());
    insert->set_num_rows(row_count);
    GeneratedData generated;
    generated.raw_ = insert.release();
    generated.schema_ = schema;
    generated.row_ids_ = ids;
    generated.timestamps_.assign(ids.begin(), ids.end());
    TargetBitmap data(starts.back(), true);
    TargetBitmap valid(starts.back(), true);
    for (int64_t i = 0; i < starts.back(); ++i) {
        data[i] = i % 3 != 0;
        valid[i] = i % 5 != 0;
    }
    for (bool sealed : {false, true}) {
        SCOPED_TRACE(sealed);
        std::unique_ptr<SegmentInternalInterface> segment;
        if (sealed) {
            segment = CreateSealedWithFieldDataLoaded(schema, generated);
        } else {
            auto growing = CreateGrowingSegment(schema, empty_index_meta);
            growing->PreInsert(row_count);
            growing->Insert(0,
                            row_count,
                            ids.data(),
                            generated.timestamps_.data(),
                            generated.raw_);
            segment = std::move(growing);
        }
        exec::QueryContext query(
            "row_selectivity", segment.get(), row_count, MAX_TIMESTAMP);
        exec::ExecContext exec(&query);
        for (const auto type : {expr::MatchType::MatchAny,
                                expr::MatchType::MatchAll,
                                expr::MatchType::MatchLeast,
                                expr::MatchType::MatchMost,
                                expr::MatchType::MatchExact}) {
            auto child = std::make_shared<RecordingMatchElementExpr>(
                starts, data, valid, batch_rows);
            auto logical = std::make_shared<expr::MatchExpr>(
                "struct_array", type, 1, expr::TypedExprPtr{});
            exec::PhyMatchFilterExpr match({child},
                                           logical,
                                           "row_gate",
                                           nullptr,
                                           segment.get(),
                                           row_count,
                                           batch_rows);
            exec::EvalCtx ctx(&exec);
            for (int batch = 0; batch < 6; ++batch) {
                TargetBitmap candidates(batch_rows, false);
                // 2.5%, exactly 5%, 7.5%, 97.5% short rows; then one long
                // row (2.5% rows but >98% elements), followed by a full batch.
                const int short_rows = batch < 3 ? batch + 1 : 39;
                for (int i = 1; i <= short_rows; ++i) candidates[i] = true;
                if (batch == 4) {
                    candidates.reset();
                    candidates[0] = true;
                }
                if (batch == 5)
                    candidates.set();
                ctx.set_bitmap_input(candidates.view());
                VectorPtr result;
                match.Eval(ctx, result);
                auto output = std::dynamic_pointer_cast<ColumnVector>(result);
                ASSERT_NE(output, nullptr);
                TargetBitmapView hits(output->GetRawData(), output->size());
                for (int i = 0; i < batch_rows; ++i) {
                    if (!candidates[i])
                        continue;
                    const auto row = batch * batch_rows + i;
                    EXPECT_EQ(
                        hits[i],
                        MatchSingleRowReference(starts[row],
                                                starts[row + 1] - starts[row],
                                                data,
                                                valid,
                                                type,
                                                1));
                }
            }
            EXPECT_EQ(
                child->offset_calls,
                (std::vector<bool>{true, true, false, false, false, false}));
            EXPECT_EQ(child->moves, 2);
        }
        // A short-circuited offset batch must advance both real AND leaves
        // before the next batch resumes sequential evaluation.
        ScopedSchemaHandle handle(*schema);
        const auto bytes = handle.Parse(
            "match_any(struct_array, $[sub_int] >= 3090 && $[sub_int] >= "
            "6000)");
        auto plan =
            CreateRetrievePlanByExpr(schema, bytes.data(), bytes.size());
        auto filter = std::dynamic_pointer_cast<const plan::FilterBitsNode>(
            plan->plan_node_->plannodes_->sources().front());
        ASSERT_NE(filter, nullptr);
        exec::ExprSet expressions({filter->filter()}, &exec);
        exec::EvalCtx ctx(&exec);
        TargetBitmap candidates(batch_rows, false);
        candidates[1] = true;
        ctx.set_bitmap_input(candidates.view());
        std::vector<VectorPtr> result;
        expressions.Eval(ctx, result);
        auto first = std::dynamic_pointer_cast<ColumnVector>(result[0]);
        ASSERT_NE(first, nullptr);
        EXPECT_FALSE(TargetBitmapView(first->GetRawData(), first->size())[1]);
        ctx.clear_bitmap_input();
        expressions.Eval(ctx, result);
        auto second = std::dynamic_pointer_cast<ColumnVector>(result[0]);
        ASSERT_NE(second, nullptr);
        EXPECT_TRUE(
            TargetBitmapView(second->GetRawData(), second->size()).all());
    }
}

INSTANTIATE_TEST_SUITE_P(GrowingAndSealed,
                         MatchExprCandidateTest,
                         ::testing::Bool());

}  // namespace

// C18: element predicates are three-valued; an UNKNOWN element is a miss and
// MATCH_* yields only TRUE/FALSE. Element-level predicates on element-nullable
// sub-fields are still rejected, so the element results are injected as
// bitmaps that encode the three-valued outcome of each predicate.
TEST(MatchExprUnknownElements, UnknownElementIsMiss) {
    // Per row: element (match, valid). U is valid=0; its match bit is set on
    // some elements to check that it is ignored.
    struct Elem {
        bool match;
        bool valid;
    };
    constexpr Elem T{true, true};
    constexpr Elem F{false, true};
    constexpr Elem U0{false, false};
    constexpr Elem U1{true, false};
    struct Row {
        std::string name;
        std::vector<Elem> elems;
        expr::MatchType type;
        int64_t threshold;
        bool expected;
    };
    using MT = expr::MatchType;
    const std::vector<Row> rows = {
        // b = [3, NULL], $[b] > 0
        {"ALL [3,NULL]", {T, U0}, MT::MatchAll, 0, false},
        {"ALL [3,NULL] (U bit set)", {T, U1}, MT::MatchAll, 0, false},
        // b = [NULL, NULL]
        {"ALL [NULL,NULL]", {U0, U1}, MT::MatchAll, 0, false},
        {"ANY [NULL,NULL]", {U1, U0}, MT::MatchAny, 0, false},
        // b = []
        {"ALL []", {}, MT::MatchAll, 0, true},
        {"ANY []", {}, MT::MatchAny, 0, false},
        // b = [NULL, NULL, 5], $[b] > 0
        {"LEAST(2) [NULL,NULL,5]", {U1, U0, T}, MT::MatchLeast, 2, false},
        {"MOST(1) [NULL,NULL,5]", {U1, U0, T}, MT::MatchMost, 1, true},
        {"EXACT(1) [NULL,NULL,5]", {U1, U0, T}, MT::MatchExact, 1, true},
        // s = [{a:1, b:NULL}, {a:2, b:3}]
        // $[b] != 1 -> (U, T)
        {"ALL $[b] != 1", {U0, T}, MT::MatchAll, 0, false},
        // !($[b] == 3) -> !(U, T) = (U, F)
        {"ANY !($[b] == 3)", {U1, F}, MT::MatchAny, 0, false},
        // $[a] == 1 && $[b] == 3 -> (T && U, F && T) = (U, F)
        {"ANY $[a]==1 && $[b]==3", {U0, F}, MT::MatchAny, 0, false},
        // $[a] == 1 || $[b] == 3 -> (T || U, F || T) = (T, T)
        {"ANY $[a]==1 || $[b]==3", {T, T}, MT::MatchAny, 0, true},
        // A whole row of UNKNOWN elements on the word path.
        {"ALL 70 x U", std::vector<Elem>(70, U1), MT::MatchAll, 0, false},
        {"ALL 70 x T", std::vector<Elem>(70, T), MT::MatchAll, 0, true},
    };

    auto schema = std::make_shared<Schema>();
    auto int64_fid = schema->AddDebugField("id", DataType::INT64);
    schema->set_primary_field_id(int64_fid);
    auto sub_int_fid = schema->AddDebugArrayField(
        "struct_array[sub_int]", DataType::INT32, false);

    const int64_t row_count = rows.size();
    auto insert_data = std::make_unique<InsertRecordProto>();
    std::vector<int64_t> ids(row_count);
    std::vector<idx_t> row_ids(row_count);
    std::vector<Timestamp> timestamps(row_count);
    std::vector<milvus::proto::schema::ScalarField> sub_int_data(row_count);
    int64_t elem_count = 0;
    for (int64_t row = 0; row < row_count; ++row) {
        ids[row] = row;
        row_ids[row] = row;
        timestamps[row] = row;
        for (size_t i = 0; i < rows[row].elems.size(); ++i) {
            sub_int_data[row].mutable_int_data()->add_data(i);
        }
        elem_count += rows[row].elems.size();
    }
    auto id_array = CreateDataArrayFrom(
        ids.data(), nullptr, row_count, schema->operator[](int64_fid));
    insert_data->mutable_fields_data()->AddAllocated(id_array.release());
    auto sub_int_array = CreateDataArrayFrom(sub_int_data.data(),
                                             nullptr,
                                             row_count,
                                             schema->operator[](sub_int_fid));
    insert_data->mutable_fields_data()->AddAllocated(sub_int_array.release());
    insert_data->set_num_rows(row_count);
    auto segment = CreateGrowingSegment(schema, empty_index_meta);
    const auto reserved_offset = segment->PreInsert(row_count);
    segment->Insert(reserved_offset,
                    row_count,
                    row_ids.data(),
                    timestamps.data(),
                    insert_data.get());

    exec::QueryContext query_context(
        "match_unknown_elements", segment.get(), row_count, MAX_TIMESTAMP);
    exec::ExecContext exec_context(&query_context);
    // Evaluate each row on its own (one batch of all rows, one match type
    // per row), sequentially and through offset input.
    int64_t elem_start = 0;
    for (int64_t row = 0; row < row_count; ++row) {
        const auto& r = rows[row];
        SCOPED_TRACE(r.name);
        TargetBitmap matches(elem_count, false);
        TargetBitmap valid(elem_count, true);
        for (size_t i = 0; i < r.elems.size(); ++i) {
            matches[elem_start + i] = r.elems[i].match;
            valid[elem_start + i] = r.elems[i].valid;
        }
        auto logical_expr = std::make_shared<expr::MatchExpr>(
            "struct_array", r.type, r.threshold, expr::TypedExprPtr{});

        std::vector<std::shared_ptr<exec::Expr>> inputs = {
            std::make_shared<FixedBitmapExpr>(matches.clone(), valid.clone())};
        exec::PhyMatchFilterExpr batch_expr(inputs,
                                            logical_expr,
                                            "PhyMatchFilterExpr",
                                            nullptr,
                                            segment.get(),
                                            row_count,
                                            row_count);
        exec::EvalCtx batch_context(&exec_context);
        VectorPtr batch_result;
        batch_expr.Eval(batch_context, batch_result);
        auto batch_output =
            std::dynamic_pointer_cast<ColumnVector>(batch_result);
        ASSERT_NE(batch_output, nullptr);
        ASSERT_EQ(batch_output->size(), row_count);
        TargetBitmapView batch_bits(batch_output->GetRawData(), row_count);
        TargetBitmapView batch_valid(batch_output->GetValidRawData(),
                                     row_count);
        EXPECT_EQ(batch_bits[row], r.expected) << "batch";
        EXPECT_TRUE(batch_valid[row]) << "batch";

        // Offset input: only this row, so its elements start at bit 0.
        TargetBitmap row_matches(r.elems.size(), false);
        TargetBitmap row_valid(r.elems.size(), true);
        for (size_t i = 0; i < r.elems.size(); ++i) {
            row_matches[i] = r.elems[i].match;
            row_valid[i] = r.elems[i].valid;
        }
        std::vector<std::shared_ptr<exec::Expr>> offset_inputs = {
            std::make_shared<FixedBitmapExpr>(std::move(row_matches),
                                              std::move(row_valid))};
        exec::PhyMatchFilterExpr offset_expr(offset_inputs,
                                             logical_expr,
                                             "PhyMatchFilterExpr",
                                             nullptr,
                                             segment.get(),
                                             row_count,
                                             row_count);
        exec::OffsetVector offsets = {static_cast<int32_t>(row)};
        exec::EvalCtx offset_context(&exec_context);
        offset_context.set_offset_input(&offsets);
        VectorPtr offset_result;
        offset_expr.Eval(offset_context, offset_result);
        auto offset_output =
            std::dynamic_pointer_cast<ColumnVector>(offset_result);
        ASSERT_NE(offset_output, nullptr);
        ASSERT_EQ(offset_output->size(), 1);
        TargetBitmapView offset_bits(offset_output->GetRawData(), 1);
        TargetBitmapView offset_valid(offset_output->GetValidRawData(), 1);
        EXPECT_EQ(offset_bits[0], r.expected) << "offsets";
        EXPECT_TRUE(offset_valid[0]) << "offsets";

        elem_start += r.elems.size();
    }
}

TEST(MatchExprZeroElementBatch,
     NullableNestedRowsAcrossConsecutiveEmptyBatches) {
    struct BatchSizeGuard {
        int64_t saved;
        ~BatchSizeGuard() {
            EXEC_EVAL_EXPR_BATCH_SIZE.store(saved);
        }
    } guard{EXEC_EVAL_EXPR_BATCH_SIZE.load()};
    EXEC_EVAL_EXPR_BATCH_SIZE.store(2);

    auto schema = std::make_shared<Schema>();
    auto int64_fid = schema->AddDebugField("id", DataType::INT64);
    schema->set_primary_field_id(int64_fid);
    const auto nested_int_fid = FieldId(int64_fid.get() + 1);
    proto::schema::TypeSchema nested_int_type;
    nested_int_type.set_nullable(true);
    nested_int_type.mutable_array_element()
        ->mutable_array_element()
        ->set_leaf_type(proto::schema::DataType::Int32);
    schema->AddField(FieldMeta(FieldName("struct_array[nested_values]"),
                               nested_int_fid,
                               DataType::ARRAY,
                               DataType::ARRAY,
                               true,
                               false,
                               std::nullopt,
                               std::string{},
                               std::make_optional(std::move(nested_int_type))));

    constexpr int64_t N = 7;
    auto insert_data = std::make_unique<InsertRecordProto>();

    std::vector<int64_t> ids(N);
    std::iota(ids.begin(), ids.end(), 0);
    auto id_array = CreateDataArrayFrom(
        ids.data(), nullptr, N, schema->operator[](int64_fid));
    insert_data->mutable_fields_data()->AddAllocated(id_array.release());

    auto* nested_int_field = insert_data->add_fields_data();
    nested_int_field->set_field_id(nested_int_fid.get());
    nested_int_field->set_field_name("struct_array[nested_values]");
    nested_int_field->set_type(proto::schema::DataType::Array);
    for (const bool valid : {false, true, true, false, true, true, true}) {
        nested_int_field->mutable_scalars()->add_valid_data(valid);
    }
    auto* nested_int_rows =
        nested_int_field->mutable_scalars()->mutable_array_data();
    nested_int_rows->set_element_type(proto::schema::DataType::Array);
    auto append_row =
        [nested_int_rows](const std::vector<std::vector<int32_t>>& children) {
            auto* row = nested_int_rows->add_data()->mutable_array_data();
            row->set_element_type(proto::schema::DataType::Int32);
            for (const auto& child_values : children) {
                auto* child = row->add_data()->mutable_int_data();
                for (const auto value : child_values) {
                    child->add_data(value);
                }
            }
        };
    // NULL rows retain non-empty physical payloads. As with regular ARRAY,
    // field validity is authoritative and these elements are not logical rows.
    append_row({{7000}});
    append_row({});
    append_row({});
    append_row({{8000}});
    append_row({});
    append_row({{9001}});
    append_row({{1}});
    insert_data->set_num_rows(N);

    std::vector<Timestamp> timestamps(N);
    std::iota(timestamps.begin(), timestamps.end(), 0);
    auto& config = SegcoreConfig::default_config();
    ScopedSegcoreConfigRestore config_restore(config);
    config.set_chunk_rows(2);
    auto segment = CreateGrowingSegment(schema, empty_index_meta, 1, config);
    const auto reserved_offset = segment->PreInsert(N);
    segment->Insert(
        reserved_offset, N, ids.data(), timestamps.data(), insert_data.get());
    ScopedSchemaHandle schema_handle(*schema);
    auto retrieve = [&](const std::string& expression)
        -> std::unique_ptr<proto::segcore::RetrieveResults> {
        const auto plan_bytes = schema_handle.Parse(expression);
        auto plan = CreateRetrievePlanByExpr(
            schema, plan_bytes.data(), plan_bytes.size());
        EXPECT_NE(plan, nullptr);
        if (plan == nullptr) {
            return nullptr;
        }
        return segment->Retrieve(
            nullptr, plan.get(), 1L << 63, DEFAULT_MAX_OUTPUT_SIZE, false);
    };

    // Rows [0, 1] and [2, 3] form two consecutive batches with no elements.
    // The child cursor must still advance before rows 5 and 6 are evaluated.
    auto match_any = retrieve(
        "match_any(struct_array, array_contains($[nested_values], 9001))");
    ASSERT_NE(match_any, nullptr);
    ASSERT_EQ(match_any->offset_size(), 1);
    EXPECT_EQ(match_any->offset(0), 5);

    // Empty non-null rows match_all vacuously; nullable StructArray rows 0
    // and 3 must remain invalid and therefore must not be returned.
    auto match_all = retrieve(
        "match_all(struct_array, array_length($[nested_values]) >= 0)");
    ASSERT_NE(match_all, nullptr);
    const std::vector<int64_t> expected = {1, 2, 4, 5, 6};
    ASSERT_EQ(match_all->offset_size(), expected.size());
    for (size_t i = 0; i < expected.size(); ++i) {
        EXPECT_EQ(match_all->offset(i), expected[i]);
    }

    // Row-level length uses the recursive ARRAY root and must preserve field
    // nullability: null rows 0 and 3 do not match length zero.
    auto root_length =
        retrieve("array_length(struct_array[nested_values]) == 0");
    ASSERT_NE(root_length, nullptr);
    const std::vector<int64_t> expected_empty = {1, 2, 4};
    ASSERT_EQ(root_length->offset_size(), expected_empty.size());
    for (size_t i = 0; i < expected_empty.size(); ++i) {
        EXPECT_EQ(root_length->offset(i), expected_empty[i]);
    }
}

TEST(MatchExprNestedArrayExpressions, MatchFamilyGrowingAndSealed) {
    const auto saved_batch_size = EXEC_EVAL_EXPR_BATCH_SIZE.load();
    EXEC_EVAL_EXPR_BATCH_SIZE.store(2);
    auto batch_size_guard = folly::makeGuard([saved_batch_size] {
        EXEC_EVAL_EXPR_BATCH_SIZE.store(saved_batch_size);
    });

    auto schema = std::make_shared<Schema>();
    const auto int64_fid = schema->AddDebugField("id", DataType::INT64);
    schema->set_primary_field_id(int64_fid);

    const auto nested_int_fid = FieldId(int64_fid.get() + 1);
    proto::schema::TypeSchema nested_int_type;
    nested_int_type.mutable_array_element()
        ->mutable_array_element()
        ->set_leaf_type(proto::schema::DataType::Int32);
    schema->AddField(FieldMeta(FieldName("struct_array[nested_values]"),
                               nested_int_fid,
                               DataType::ARRAY,
                               DataType::ARRAY,
                               false,
                               false,
                               std::nullopt,
                               std::string{},
                               std::make_optional(std::move(nested_int_type))));

    const auto nested_string_fid = FieldId(int64_fid.get() + 2);
    proto::schema::TypeSchema nested_string_type;
    nested_string_type.mutable_array_element()
        ->mutable_array_element()
        ->set_leaf_type(proto::schema::DataType::VarChar);
    schema->AddField(
        FieldMeta(FieldName("struct_array[nested_strings]"),
                  nested_string_fid,
                  DataType::ARRAY,
                  DataType::ARRAY,
                  false,
                  false,
                  std::nullopt,
                  std::string{},
                  std::make_optional(std::move(nested_string_type))));

    constexpr int64_t row_count = 4;
    auto insert_data = std::make_unique<InsertRecordProto>();
    std::vector<int64_t> ids = {0, 1, 2, 3};
    auto id_array = CreateDataArrayFrom(
        ids.data(), nullptr, row_count, schema->operator[](int64_fid));
    insert_data->mutable_fields_data()->AddAllocated(id_array.release());

    auto* nested_int_field = insert_data->add_fields_data();
    nested_int_field->set_field_id(nested_int_fid.get());
    nested_int_field->set_field_name("struct_array[nested_values]");
    nested_int_field->set_type(proto::schema::DataType::Array);
    auto* nested_int_rows =
        nested_int_field->mutable_scalars()->mutable_array_data();
    nested_int_rows->set_element_type(proto::schema::DataType::Array);
    auto append_int_row =
        [nested_int_rows](const std::vector<std::vector<int32_t>>& children) {
            auto* row = nested_int_rows->add_data()->mutable_array_data();
            row->set_element_type(proto::schema::DataType::Int32);
            for (const auto& child_values : children) {
                auto* child = row->add_data()->mutable_int_data();
                for (const auto value : child_values) {
                    child->add_data(value);
                }
            }
        };
    append_int_row({{1, 2}, {3, 4}});
    append_int_row({{5, 6}, {7}});
    append_int_row({{8}});
    append_int_row({{9, 10}, {11, 12}, {13}});

    auto* nested_string_field = insert_data->add_fields_data();
    nested_string_field->set_field_id(nested_string_fid.get());
    nested_string_field->set_field_name("struct_array[nested_strings]");
    nested_string_field->set_type(proto::schema::DataType::Array);
    auto* nested_string_rows =
        nested_string_field->mutable_scalars()->mutable_array_data();
    nested_string_rows->set_element_type(proto::schema::DataType::Array);
    auto append_string_row =
        [nested_string_rows](
            const std::vector<std::vector<std::string>>& children) {
            auto* row = nested_string_rows->add_data()->mutable_array_data();
            row->set_element_type(proto::schema::DataType::VarChar);
            for (const auto& child_values : children) {
                auto* child = row->add_data()->mutable_string_data();
                for (const auto& value : child_values) {
                    child->add_data(value);
                }
            }
        };
    append_string_row({{"abc", "x"}, {"efg"}});
    append_string_row({{"abc"}, {"abc", "efg"}});
    append_string_row({{}});
    append_string_row({{"tail"}, {"abc", "efg"}, {"zzz"}});
    insert_data->set_num_rows(row_count);

    struct TestCase {
        std::string expression;
        std::vector<int64_t> expected_offsets;
    };
    const std::vector<TestCase> cases = {
        {"array_length(struct_array[nested_values]) == 2", {0, 1}},
        {"match_any(struct_array, "
         "array_length($[nested_values]) == 2)",
         {0, 1, 3}},
        {"match_all(struct_array, "
         "array_length($[nested_values]) == 2)",
         {0}},
        {"match_least(struct_array, "
         "array_length($[nested_values]) == 2, threshold=2)",
         {0, 3}},
        {"match_most(struct_array, "
         "array_length($[nested_values]) == 2, threshold=1)",
         {1, 2}},
        {"match_exact(struct_array, "
         "array_length($[nested_values]) == 2, threshold=2)",
         {0, 3}},
        {"match_any(struct_array, "
         "array_contains($[nested_values], 7))",
         {1}},
        {"match_all(struct_array, "
         "array_contains_any($[nested_values], [1, 4]))",
         {0}},
        {"match_any(struct_array, "
         "array_contains_all($[nested_values], [9, 10]))",
         {3}},
        {"match_any(struct_array, "
         "array_contains($[nested_strings], \"efg\"))",
         {0, 1, 3}},
        {"match_all(struct_array, "
         "array_contains_any($[nested_strings], [\"abc\", \"tail\"]))",
         {1}},
        {"match_any(struct_array, "
         "array_contains_all($[nested_strings], [\"abc\", \"efg\"]))",
         {1, 3}},
        {"match_all(struct_array, "
         "array_contains_all($[nested_strings], []))",
         {0, 1, 2, 3}},
        {"match_any(struct_array, "
         "array_contains_any($[nested_strings], []))",
         {}},
    };

    ScopedSchemaHandle schema_handle(*schema);
    auto check_segment = [&](SegmentInternalInterface* segment,
                             const char* segment_name) {
        for (const auto& test : cases) {
            SCOPED_TRACE(std::string(segment_name) + ": " + test.expression);
            const auto plan_bytes = schema_handle.Parse(test.expression);
            auto plan = CreateRetrievePlanByExpr(
                schema, plan_bytes.data(), plan_bytes.size());
            ASSERT_NE(plan, nullptr);

            auto result = segment->Retrieve(
                nullptr, plan.get(), 1L << 63, DEFAULT_MAX_OUTPUT_SIZE, false);
            ASSERT_NE(result, nullptr);
            ASSERT_EQ(result->offset_size(), test.expected_offsets.size());
            for (size_t i = 0; i < test.expected_offsets.size(); ++i) {
                EXPECT_EQ(result->offset(i), test.expected_offsets[i]);
            }
        }

        const std::string offset_expression =
            "match_any(struct_array, "
            "array_contains_all($[nested_values], [9, 10]))";
        const auto plan_bytes = schema_handle.Parse(offset_expression);
        auto plan = CreateRetrievePlanByExpr(
            schema, plan_bytes.data(), plan_bytes.size());
        ASSERT_NE(plan, nullptr);
        const auto& sources = plan->plan_node_->plannodes_->sources();
        ASSERT_EQ(sources.size(), 1);
        auto* filter_node = sources.front().get();
        ASSERT_NE(filter_node, nullptr);
        exec::OffsetVector offsets = {3, 1, 0};
        auto output = test::gen_filter_res(
            filter_node, segment, row_count, MAX_TIMESTAMP, &offsets);
        ASSERT_EQ(output->size(), offsets.size());
        TargetBitmapView output_data(output->GetRawData(), output->size());
        EXPECT_TRUE(output_data[0]);
        EXPECT_FALSE(output_data[1]);
        EXPECT_FALSE(output_data[2]);

        const std::string length_offset_expression =
            "match_all(struct_array, "
            "array_length($[nested_values]) == 2)";
        const auto length_plan_bytes =
            schema_handle.Parse(length_offset_expression);
        auto length_plan = CreateRetrievePlanByExpr(
            schema, length_plan_bytes.data(), length_plan_bytes.size());
        ASSERT_NE(length_plan, nullptr);
        const auto& length_sources =
            length_plan->plan_node_->plannodes_->sources();
        ASSERT_EQ(length_sources.size(), 1);
        auto* length_filter_node = length_sources.front().get();
        ASSERT_NE(length_filter_node, nullptr);
        exec::OffsetVector length_offsets = {3, 1, 0};
        auto length_output = test::gen_filter_res(length_filter_node,
                                                  segment,
                                                  row_count,
                                                  MAX_TIMESTAMP,
                                                  &length_offsets);
        ASSERT_EQ(length_output->size(), length_offsets.size());
        TargetBitmapView length_output_data(length_output->GetRawData(),
                                            length_output->size());
        EXPECT_FALSE(length_output_data[0]);
        EXPECT_FALSE(length_output_data[1]);
        EXPECT_TRUE(length_output_data[2]);

        const std::string row_length_offset_expression =
            "array_length(struct_array[nested_values]) == 2";
        const auto row_length_plan_bytes =
            schema_handle.Parse(row_length_offset_expression);
        auto row_length_plan = CreateRetrievePlanByExpr(
            schema, row_length_plan_bytes.data(), row_length_plan_bytes.size());
        ASSERT_NE(row_length_plan, nullptr);
        const auto& row_length_sources =
            row_length_plan->plan_node_->plannodes_->sources();
        ASSERT_EQ(row_length_sources.size(), 1);
        auto* row_length_filter_node = row_length_sources.front().get();
        ASSERT_NE(row_length_filter_node, nullptr);
        exec::OffsetVector row_length_offsets = {3, 1, 0};
        auto row_length_output = test::gen_filter_res(row_length_filter_node,
                                                      segment,
                                                      row_count,
                                                      MAX_TIMESTAMP,
                                                      &row_length_offsets);
        ASSERT_EQ(row_length_output->size(), row_length_offsets.size());
        TargetBitmapView row_length_output_data(row_length_output->GetRawData(),
                                                row_length_output->size());
        EXPECT_FALSE(row_length_output_data[0]);
        EXPECT_TRUE(row_length_output_data[1]);
        EXPECT_TRUE(row_length_output_data[2]);
    };

    std::vector<idx_t> row_ids = {0, 1, 2, 3};
    std::vector<Timestamp> timestamps = {0, 1, 2, 3};
    {
        auto& config = SegcoreConfig::default_config();
        ScopedSegcoreConfigRestore config_restore(config);
        config.set_chunk_rows(2);
        auto growing =
            CreateGrowingSegment(schema, empty_index_meta, 1, config);
        const auto reserved_offset = growing->PreInsert(row_count);
        growing->Insert(reserved_offset,
                        row_count,
                        row_ids.data(),
                        timestamps.data(),
                        insert_data.get());
        ASSERT_GT(growing->num_chunk(nested_int_fid), 1);
        check_segment(growing.get(), "growing multi-chunk");
    }

    {
        auto& mmap_config = storage::MmapManager::GetInstance().GetMmapConfig();
        const auto saved_growing_mmap = mmap_config.GetEnableGrowingMmap();
        mmap_config.growing_enable_mmap = true;
        auto mmap_guard = folly::makeGuard([&mmap_config, saved_growing_mmap] {
            mmap_config.growing_enable_mmap = saved_growing_mmap;
        });

        auto& config = SegcoreConfig::default_config();
        ScopedSegcoreConfigRestore config_restore(config);
        config.set_chunk_rows(2);
        auto growing =
            CreateGrowingSegment(schema, empty_index_meta, 1, config);
        const auto reserved_offset = growing->PreInsert(row_count);
        growing->Insert(reserved_offset,
                        row_count,
                        row_ids.data(),
                        timestamps.data(),
                        insert_data.get());
        auto* growing_impl = dynamic_cast<SegmentGrowingImpl*>(growing.get());
        ASSERT_NE(growing_impl, nullptr);
        EXPECT_TRUE(growing_impl->get_insert_record()
                        .get_data<ArrayValue>(nested_int_fid)
                        ->is_mmap());
        check_segment(growing.get(), "growing mmap multi-chunk");
    }

    proto::schema::CollectionSchema storage_schema_proto;
    auto add_system_field = [&](FieldId field_id, const char* name) {
        auto* field = storage_schema_proto.add_fields();
        field->set_fieldid(field_id.get());
        field->set_name(name);
        field->set_data_type(proto::schema::DataType::Int64);
    };
    add_system_field(RowFieldID, "RowID");
    add_system_field(TimestampFieldID, "Timestamp");
    const auto user_schema_proto = schema->ToProto();
    for (const auto& field : user_schema_proto.fields()) {
        auto* storage_field = storage_schema_proto.add_fields();
        *storage_field = field;
        if (field.fieldid() == nested_int_fid.get() ||
            field.fieldid() == nested_string_fid.get()) {
            auto* mmap = storage_field->add_type_params();
            mmap->set_key(MMAP_ENABLED_KEY);
            mmap->set_value("false");
        }
    }
    auto storage_schema = Schema::ParseFrom(storage_schema_proto);

    const auto unique =
        std::chrono::steady_clock::now().time_since_epoch().count();
    const auto segment_path =
        (std::filesystem::temp_directory_path() /
         ("milvus_match_nested_array_v3_" + std::to_string(unique)))
            .string();
    std::filesystem::remove_all(segment_path);
    auto directory_guard = folly::makeGuard(
        [&segment_path] { std::filesystem::remove_all(segment_path); });

    auto build_int64 = [](const auto& values) {
        arrow::Int64Builder builder;
        for (const auto value : values) {
            AssertInfo(builder.Append(static_cast<int64_t>(value)).ok(),
                       "failed to append nested expression test int64");
        }
        std::shared_ptr<arrow::Array> output;
        AssertInfo(builder.Finish(&output).ok(),
                   "failed to finish nested expression test int64");
        return output;
    };
    auto int_values = std::make_shared<arrow::Int32Builder>();
    auto int_inner = std::make_shared<arrow::ListBuilder>(
        arrow::default_memory_pool(),
        int_values,
        arrow::list(arrow::field("item", arrow::int32(), false)));
    arrow::ListBuilder int_outer(
        arrow::default_memory_pool(),
        int_inner,
        GetArrowDataType((*storage_schema)[nested_int_fid]));
    for (const auto& row : nested_int_rows->data()) {
        ASSERT_TRUE(int_outer.Append().ok());
        for (const auto& child : row.array_data().data()) {
            ASSERT_TRUE(int_inner->Append().ok());
            for (const auto value : child.int_data().data()) {
                ASSERT_TRUE(int_values->Append(value).ok());
            }
        }
    }
    std::shared_ptr<arrow::Array> nested_int_array;
    ASSERT_TRUE(int_outer.Finish(&nested_int_array).ok());

    auto string_values = std::make_shared<arrow::StringBuilder>();
    auto string_inner = std::make_shared<arrow::ListBuilder>(
        arrow::default_memory_pool(),
        string_values,
        arrow::list(arrow::field("item", arrow::utf8(), false)));
    arrow::ListBuilder string_outer(
        arrow::default_memory_pool(),
        string_inner,
        GetArrowDataType((*storage_schema)[nested_string_fid]));
    for (const auto& row : nested_string_rows->data()) {
        ASSERT_TRUE(string_outer.Append().ok());
        for (const auto& child : row.array_data().data()) {
            ASSERT_TRUE(string_inner->Append().ok());
            for (const auto& value : child.string_data().data()) {
                ASSERT_TRUE(string_values->Append(value).ok());
            }
        }
    }
    std::shared_ptr<arrow::Array> nested_string_array;
    ASSERT_TRUE(string_outer.Finish(&nested_string_array).ok());

    auto loon_schema = storage_schema->ConvertToLoonArrowSchema();
    std::unordered_map<FieldId, std::shared_ptr<arrow::Array>> columns = {
        {RowFieldID, build_int64(row_ids)},
        {TimestampFieldID, build_int64(timestamps)},
        {int64_fid, build_int64(ids)},
        {nested_int_fid, nested_int_array},
        {nested_string_fid, nested_string_array},
    };
    arrow::ArrayVector ordered_columns;
    for (const auto& id : storage_schema->get_field_ids()) {
        ordered_columns.push_back(columns.at(id));
    }
    std::vector<std::shared_ptr<arrow::RecordBatch>> batches;
    for (int64_t offset = 0; offset < row_count; offset += 2) {
        arrow::ArrayVector sliced;
        for (const auto& column : ordered_columns) {
            sliced.push_back(column->Slice(offset, 2));
        }
        batches.push_back(arrow::RecordBatch::Make(loon_schema, 2, sliced));
    }
    const auto committed_version = test::WriteRecordBatchesToV3(
        storage_schema,
        segment_path,
        batches,
        test::GenerateColumnGroupPattern(storage_schema));

    const auto manifest_path =
        "{\"base_path\":\"" + segment_path +
        "\",\"ver\":" + std::to_string(committed_version) + "}";
    proto::segcore::SegmentLoadInfo load_info;
    load_info.set_collectionid(1);
    load_info.set_partitionid(2);
    load_info.set_storageversion(STORAGE_V3);
    load_info.set_num_of_rows(row_count);
    load_info.set_manifest_path(manifest_path);
    load_info.set_insert_channel("nested-array-match-test");

    auto load_sealed = [&](SchemaPtr load_schema, int64_t segment_id) {
        auto segment_load_info = load_info;
        segment_load_info.set_segmentid(segment_id);
        auto sealed = CreateSealedSegment(
            std::move(load_schema), empty_index_meta, segment_id);
        sealed->SetLoadInfo(segment_load_info);
        tracer::TraceContext trace_ctx;
        sealed->Load(trace_ctx, nullptr);
        return sealed;
    };

    auto sealed = load_sealed(storage_schema, 3);
    EXPECT_FALSE(sealed->is_mmap_field(nested_int_fid));
    check_segment(sealed.get(), "sealed");

    auto mmap_schema_proto = storage_schema_proto;
    for (auto& field : *mmap_schema_proto.mutable_fields()) {
        if (field.fieldid() != nested_int_fid.get() &&
            field.fieldid() != nested_string_fid.get()) {
            continue;
        }
        for (auto& type_param : *field.mutable_type_params()) {
            if (type_param.key() == MMAP_ENABLED_KEY) {
                type_param.set_value("true");
            }
        }
    }
    auto sealed_mmap = load_sealed(Schema::ParseFrom(mmap_schema_proto), 4);
    EXPECT_TRUE(sealed_mmap->is_mmap_field(nested_int_fid));
    check_segment(sealed_mmap.get(), "sealed mmap");
}

namespace {

std::unique_ptr<InsertRecordProto>
BuildNullableStructInsertData(const std::shared_ptr<Schema>& schema,
                              FieldId int64_fid,
                              FieldId sub_int_fid) {
    constexpr int64_t row_count = 5;
    auto insert_data = std::make_unique<InsertRecordProto>();

    std::vector<int64_t> ids(row_count);
    std::iota(ids.begin(), ids.end(), 0);
    auto id_array = CreateDataArrayFrom(
        ids.data(), nullptr, row_count, schema->operator[](int64_fid));
    insert_data->mutable_fields_data()->AddAllocated(id_array.release());

    auto* sub_field = insert_data->add_fields_data();
    sub_field->set_field_id(sub_int_fid.get());
    sub_field->set_field_name("struct_array[sub_int]");
    sub_field->set_type(proto::schema::DataType::Array);
    auto* array_data = sub_field->mutable_scalars()->mutable_array_data();
    array_data->set_element_type(proto::schema::DataType::Int32);

    const std::vector<bool> valid = {true, false, true, true, false};
    for (auto is_valid : valid) {
        sub_field->mutable_scalars()->add_valid_data(is_valid);
    }

    auto append_row = [array_data](std::initializer_list<int32_t> values) {
        auto* row = array_data->add_data();
        for (auto value : values) {
            row->mutable_int_data()->add_data(value);
        }
    };

    append_row({1, 2});
    append_row({});
    append_row({});
    append_row({9001});
    append_row({});

    insert_data->set_num_rows(row_count);
    return insert_data;
}

std::set<int64_t>
RetrieveOffsets(SegmentInternalInterface* segment,
                const std::shared_ptr<Schema>& schema,
                const std::string& expr) {
    ScopedSchemaHandle schema_handle(*schema);
    auto plan_str = schema_handle.Parse(expr);
    auto plan =
        CreateRetrievePlanByExpr(schema, plan_str.data(), plan_str.size());
    EXPECT_NE(plan, nullptr);
    auto result = segment->Retrieve(
        nullptr, plan.get(), 1L << 63, DEFAULT_MAX_OUTPUT_SIZE, false);
    EXPECT_NE(result, nullptr);

    std::set<int64_t> offsets;
    if (result != nullptr) {
        offsets.insert(result->offset().begin(), result->offset().end());
    }
    return offsets;
}

void
CheckNullableStructExpressions(SegmentInternalInterface* segment,
                               const std::shared_ptr<Schema>& schema) {
    EXPECT_EQ(
        RetrieveOffsets(
            segment, schema, "match_any(struct_array, $[sub_int] >= 9000)"),
        (std::set<int64_t>{3}));
    EXPECT_EQ(RetrieveOffsets(
                  segment, schema, "match_all(struct_array, $[sub_int] >= 0)"),
              (std::set<int64_t>{0, 2, 3}));
    EXPECT_EQ(
        RetrieveOffsets(
            segment, schema, "not match_any(struct_array, $[sub_int] >= 9000)"),
        (std::set<int64_t>{0, 2}));
    EXPECT_TRUE(RetrieveOffsets(segment,
                                schema,
                                "match_any(struct_array, "
                                "$[sub_int] == 2147483648)")
                    .empty());
    EXPECT_EQ(RetrieveOffsets(segment,
                              schema,
                              "match_all(struct_array, "
                              "$[sub_int] != 2147483648)"),
              (std::set<int64_t>{0, 2, 3}));
    EXPECT_TRUE(RetrieveOffsets(segment,
                                schema,
                                "match_any(struct_array, "
                                "2147483648 < $[sub_int] < 2147483649)")
                    .empty());
    EXPECT_EQ(
        RetrieveOffsets(
            segment, schema, "json_contains_all(struct_array[sub_int], [])"),
        (std::set<int64_t>{0, 2, 3}));
    EXPECT_TRUE(RetrieveOffsets(segment,
                                schema,
                                "json_contains_any(struct_array[sub_int], [])")
                    .empty());
    EXPECT_EQ(
        RetrieveOffsets(segment,
                        schema,
                        "not json_contains_any(struct_array[sub_int], [])"),
        (std::set<int64_t>{0, 2, 3}));
}

std::shared_ptr<Schema>
BuildNullableStructSchema(FieldId& int64_fid, FieldId& sub_int_fid) {
    auto schema = std::make_shared<Schema>();
    int64_fid = schema->AddDebugField("id", DataType::INT64);
    schema->set_primary_field_id(int64_fid);
    sub_int_fid = schema->AddDebugArrayField(
        "struct_array[sub_int]", DataType::INT32, true);
    return schema;
}

}  // namespace

TEST(MatchExprNullableStruct, SealedPropagatesStructRowValidity) {
    FieldId int64_fid;
    FieldId sub_int_fid;
    auto schema = BuildNullableStructSchema(int64_fid, sub_int_fid);
    auto insert_data =
        BuildNullableStructInsertData(schema, int64_fid, sub_int_fid);

    GeneratedData generated_data;
    generated_data.schema_ = schema;
    generated_data.raw_ = insert_data.release();
    for (int64_t i = 0; i < 5; ++i) {
        generated_data.row_ids_.push_back(i);
        generated_data.timestamps_.push_back(i);
    }

    auto segment = CreateSealedWithFieldDataLoaded(schema, generated_data);
    CheckNullableStructExpressions(segment.get(), schema);
}

TEST(MatchExprNullableStruct, ColdMatchCancellationAndFreshContextRetry) {
    FieldId pk;
    FieldId sub;
    auto schema = BuildNullableStructSchema(pk, sub);
    auto insert_data = BuildNullableStructInsertData(schema, pk, sub);
    GeneratedData data;
    data.schema_ = schema;
    data.raw_ = insert_data.release();
    data.row_ids_ = {0, 1, 2, 3, 4};
    data.timestamps_ = {0, 1, 2, 3, 4};
    auto cm = storage::RemoteChunkManagerSingleton::GetInstance()
                  .GetRemoteChunkManager();
    auto load_info =
        PrepareInsertBinlog(kCollectionID, kPartitionID, kSegmentID, data, cm);
    load_info.field_infos.at(sub.get()).warmup_policy = "disable";
    auto segment = segcore::CreateSealedSegment(schema);
    segment->LoadFieldData(load_info);
    auto* sealed =
        dynamic_cast<segcore::ChunkedSegmentSealedImpl*>(segment.get());
    ASSERT_NE(sealed, nullptr);
    auto state = sealed->TestGetPublishedStateSnapshot();
    auto entry = state->runtime->struct_element_offsets_map.at(sub);
    auto column = state->runtime->fields.at(sub);
    const int64_t first_row = 0;
    ASSERT_NE(entry, nullptr);
    ASSERT_TRUE(column->CellsLoaded(&first_row, 1));
    // The mapping stays ready when a normal raw-data query becomes cold.
    column->ManualEvictCache();
    ASSERT_FALSE(column->CellsLoaded(&first_row, 1));

    expr::ColumnInfo column_info(
        sub, DataType::ARRAY, DataType::INT32, {}, true);
    column_info.element_level_ = true;
    proto::plan::GenericValue threshold;
    threshold.set_int64_val(-1);
    auto predicate = std::make_shared<expr::UnaryRangeFilterExpr>(
        column_info, proto::plan::OpType::GreaterEqual, threshold);
    auto logical = std::make_shared<expr::MatchExpr>(
        "struct_array", expr::MatchType::MatchAny, 0, predicate);
    auto evaluate = [&](OpContext& op_ctx) {
        exec::QueryContext context(
            "cold_match", segment.get(), 5, MAX_TIMESTAMP);
        context.set_op_context(&op_ctx);
        context.set_read_snapshot(segment->CaptureReadSnapshot());
        exec::ExecContext exec_context(&context);
        auto physical = exec::CompileExpression(logical, &context, {}, false);
        exec::EvalCtx eval_context(&exec_context);
        VectorPtr result;
        physical->Eval(eval_context, result);
        return std::dynamic_pointer_cast<ColumnVector>(result);
    };

    folly::CancellationSource cancellation;
    cancellation.requestCancellation();
    OpContext cancelled_ctx;
    cancelled_ctx.cancellation_token = cancellation.getToken();
    try {
        evaluate(cancelled_ctx);
        FAIL() << "expected MATCH to preserve query cancellation";
    } catch (const SegcoreError& error) {
        EXPECT_EQ(error.get_error_code(), ErrorCode::FollyCancel);
    }
    EXPECT_EQ(segment->GetStructElementOffsets(sub), entry);
    EXPECT_FALSE(column->CellsLoaded(&first_row, 1));

    OpContext fresh_ctx;
    auto output = evaluate(fresh_ctx);
    ASSERT_NE(output, nullptr);
    ASSERT_EQ(output->size(), 5);
    EXPECT_EQ(segment->GetStructElementOffsets(sub), entry);
    TargetBitmapView values(output->GetRawData(), output->size());
    TargetBitmapView validity(output->GetValidRawData(), output->size());
    EXPECT_TRUE(values[0]);
    EXPECT_FALSE(values[1]);  // null parent row
    EXPECT_FALSE(values[2]);  // valid empty array
    EXPECT_TRUE(values[3]);
    EXPECT_FALSE(values[4]);  // null parent row
    EXPECT_TRUE(validity[0]);
    EXPECT_FALSE(validity[1]);
    EXPECT_TRUE(validity[2]);
    EXPECT_TRUE(validity[3]);
    EXPECT_FALSE(validity[4]);
}

TEST(MatchExprNullableStruct, PinnedSchemaBuildsOldMappingAfterStructReadded) {
    FieldId pk;
    FieldId sub;
    auto schema = BuildNullableStructSchema(pk, sub);
    schema->set_schema_version(1);
    auto insert_data = BuildNullableStructInsertData(schema, pk, sub);
    GeneratedData data;
    data.schema_ = schema;
    data.raw_ = insert_data.release();
    data.row_ids_ = {0, 1, 2, 3, 4};
    data.timestamps_ = {0, 1, 2, 3, 4};
    auto segment = CreateSealedWithFieldDataLoaded(schema, data);
    auto read = segment->CaptureReadSnapshot();

    auto new_schema = std::make_shared<Schema>();
    new_schema->set_schema_version(2);
    new_schema->AddField(
        FieldName("id"), pk, DataType::INT64, false, std::nullopt);
    new_schema->set_primary_field_id(pk);
    new_schema->AddField(FieldName("struct_array[sub_int]"),
                         FieldId(sub.get() + 1),
                         DataType::ARRAY,
                         DataType::INT32,
                         true,
                         false);
    segment->Reopen(new_schema);

    auto child = std::make_shared<FixedBitmapExpr>(TargetBitmap(3, true),
                                                   TargetBitmap(3, true));
    auto logical = std::make_shared<expr::MatchExpr>(
        "struct_array", expr::MatchType::MatchAll, 0, expr::TypedExprPtr{});
    exec::PhyMatchFilterExpr physical(
        {child}, logical, "pinned_match", nullptr, segment.get(), 5, 5);
    physical.SetSnapshot(read.get());
    exec::QueryContext query_context(
        "pinned_match", segment.get(), 5, MAX_TIMESTAMP);
    query_context.set_read_snapshot(read);
    exec::ExecContext exec_context(&query_context);
    exec::EvalCtx eval_context(&exec_context);
    VectorPtr result;
    physical.Eval(eval_context, result);
    auto pinned_field = query_context.get_schema_snapshot()
                            ->GetFirstArrayFieldInStruct("struct_array")
                            .get_id();
    EXPECT_EQ(pinned_field, sub);
    EXPECT_EQ(query_context.get_struct_element_offsets(pinned_field)
                  ->GetTotalElementCount(),
              3);
    auto output = std::dynamic_pointer_cast<ColumnVector>(result);
    ASSERT_NE(output, nullptr);
    ASSERT_EQ(output->size(), 5);
    TargetBitmapView values(output->GetRawData(), output->size());
    TargetBitmapView validity(output->GetValidRawData(), output->size());
    for (int64_t i = 0; i < 5; ++i) {
        const bool valid = i == 0 || i == 2 || i == 3;
        EXPECT_EQ(values[i], valid);
        EXPECT_EQ(validity[i], valid);
    }
}

TEST(MatchExprNullableStruct, GrowingPropagatesStructRowValidity) {
    FieldId int64_fid;
    FieldId sub_int_fid;
    auto schema = BuildNullableStructSchema(int64_fid, sub_int_fid);
    auto insert_data =
        BuildNullableStructInsertData(schema, int64_fid, sub_int_fid);

    std::vector<idx_t> row_ids = {0, 1, 2, 3, 4};
    std::vector<Timestamp> timestamps = {0, 1, 2, 3, 4};
    auto segment = CreateGrowingSegment(schema, empty_index_meta);
    segment->PreInsert(row_ids.size());
    segment->Insert(0,
                    row_ids.size(),
                    row_ids.data(),
                    timestamps.data(),
                    insert_data.get());

    CheckNullableStructExpressions(segment.get(), schema);
}

TEST(MatchExprNullableStruct, NestedIndexUsesPhysicalRowValidity) {
    FieldId int64_fid;
    FieldId sub_int_fid;
    auto schema = BuildNullableStructSchema(int64_fid, sub_int_fid);
    auto insert_data =
        BuildNullableStructInsertData(schema, int64_fid, sub_int_fid);

    GeneratedData generated_data;
    generated_data.schema_ = schema;
    generated_data.raw_ = insert_data.release();
    for (int64_t i = 0; i < 5; ++i) {
        generated_data.row_ids_.push_back(i);
        generated_data.timestamps_.push_back(i);
    }
    auto segment = CreateSealedWithFieldDataLoaded(schema, generated_data);

    std::vector<boost::container::vector<int32_t>> arrays = {
        {1, 2}, {}, {}, {9001}, {}};
    auto index = std::make_unique<index::InvertedIndexTantivy<int32_t>>();
    Config cfg;
    cfg["is_array"] = true;
    cfg["is_nested_index"] = true;
    index->BuildWithRawDataForUT(arrays.size(), arrays.data(), cfg);
    LoadIndexInfo info{};
    info.field_id = sub_int_fid.get();
    info.index_params = GenIndexParams(index.get());
    info.cache_index =
        CreateTestCacheIndex("nullable_sub_int", std::move(index));
    segment->LoadIndex(info);

    auto offsets = segment->GetStructElementOffsets(sub_int_fid);
    ASSERT_TRUE(offsets->HasRowValidity());
    auto snapshot = segment->CaptureReadSnapshot();
    auto column = snapshot->GetColumn(sub_int_fid);
    ASSERT_NE(column, nullptr);
    column->ManualEvictCache();
    const int64_t first_row = 0;
    ASSERT_FALSE(column->CellsLoaded(&first_row, 1));

    EXPECT_EQ(RetrieveOffsets(segment.get(),
                              schema,
                              "match_all(struct_array, "
                              "$[sub_int] != 2147483648)"),
              (std::set<int64_t>{0, 2, 3}));
    EXPECT_EQ(
        RetrieveOffsets(segment.get(),
                        schema,
                        "not array_contains(struct_array[sub_int], 9001)"),
        (std::set<int64_t>{0, 2}));
    EXPECT_FALSE(column->CellsLoaded(&first_row, 1))
        << "indexed MATCH must use cached parent validity without raw reads";
}

TEST(MatchExprNullableStruct,
     NullRejectingSkipsSealedValidityLoopPreservingSemantics) {
    FieldId int64_fid;
    FieldId sub_int_fid;
    auto schema = BuildNullableStructSchema(int64_fid, sub_int_fid);
    auto insert_data =
        BuildNullableStructInsertData(schema, int64_fid, sub_int_fid);

    GeneratedData generated_data;
    generated_data.schema_ = schema;
    generated_data.raw_ = insert_data.release();
    for (int64_t i = 0; i < 5; ++i) {
        generated_data.row_ids_.push_back(i);
        generated_data.timestamps_.push_back(i);
    }
    auto segment = CreateSealedWithFieldDataLoaded(schema, generated_data);

    // Rows: 0:{1,2} valid, 1:{} NULL, 2:{} valid empty, 3:{9001} valid,
    // 4:{} NULL.
    ScopedSchemaHandle handle(*schema);
    auto eval_expr = [&](const std::string& expr_str, bool null_rejecting) {
        auto bytes = handle.Parse(expr_str);
        auto plan =
            CreateRetrievePlanByExpr(schema, bytes.data(), bytes.size());
        auto filter = std::dynamic_pointer_cast<const plan::FilterBitsNode>(
            plan->plan_node_->plannodes_->sources().front());
        EXPECT_NE(filter, nullptr);
        exec::QueryContext query(
            "match_null_rejecting_sealed", segment.get(), 5, MAX_TIMESTAMP);
        exec::ExecContext exec(&query);
        exec::ExprSet exprs({filter->filter()}, &exec, null_rejecting);
        exec::EvalCtx ctx(&exec);
        std::vector<VectorPtr> results;
        exprs.Eval(ctx, results);
        auto col = std::dynamic_pointer_cast<ColumnVector>(results[0]);
        EXPECT_NE(col, nullptr);
        EXPECT_EQ(col->size(), 5);
        return col;
    };

    // Quantifiers where 0-of-0 hits is FALSE skip the Sealed per-row validity
    // loop under null_rejecting=true, leaving value=false & valid=true on NULL
    // rows instead of marking valid=false.
    for (const std::string& expr_str : {
             std::string("match_any(struct_array, $[sub_int] >= 9000)"),
             std::string(
                 "match_least(struct_array, $[sub_int] >= 9000, threshold=1)"),
             std::string(
                 "match_exact(struct_array, $[sub_int] >= 9000, threshold=1)"),
         }) {
        SCOPED_TRACE(expr_str);
        auto strict_col = eval_expr(expr_str, /*null_rejecting=*/false);
        TargetBitmapView strict_val(strict_col->GetRawData(), 5);
        TargetBitmapView strict_valid(strict_col->GetValidRawData(), 5);
        EXPECT_FALSE(bool(strict_valid[1]));
        EXPECT_FALSE(bool(strict_valid[4]));
        EXPECT_TRUE(bool(strict_val[3]) && bool(strict_valid[3]));

        auto nr_col = eval_expr(expr_str, /*null_rejecting=*/true);
        TargetBitmapView nr_val(nr_col->GetRawData(), 5);
        TargetBitmapView nr_valid(nr_col->GetValidRawData(), 5);
        EXPECT_FALSE(bool(nr_val[0]));
        EXPECT_FALSE(bool(nr_val[1]));
        EXPECT_FALSE(bool(nr_val[2]));
        EXPECT_TRUE(bool(nr_val[3]));
        EXPECT_FALSE(bool(nr_val[4]));
        EXPECT_TRUE(bool(nr_valid[1]));
        EXPECT_TRUE(bool(nr_valid[4]));

        EXPECT_EQ(RetrieveOffsets(segment.get(), schema, expr_str),
                  (std::set<int64_t>{3}));
        EXPECT_EQ(
            RetrieveOffsets(segment.get(), schema, "id >= 0 && " + expr_str),
            (std::set<int64_t>{3}));
        EXPECT_EQ(
            RetrieveOffsets(segment.get(), schema, "id == 1 || " + expr_str),
            (std::set<int64_t>{1, 3}));
        // Outer NOT stops MarkNullRejecting(), preserving NULL -> UNKNOWN ->
        // excluded while keeping valid empty row 2.
        auto not_col = eval_expr("not " + expr_str, /*null_rejecting=*/true);
        TargetBitmapView not_val(not_col->GetRawData(), 5);
        TargetBitmapView not_valid(not_col->GetValidRawData(), 5);
        EXPECT_FALSE(bool(not_valid[1]));
        EXPECT_FALSE(bool(not_valid[4]));
        EXPECT_TRUE(bool(not_val[2]) && bool(not_valid[2]));
        EXPECT_EQ(RetrieveOffsets(segment.get(), schema, "not " + expr_str),
                  (std::set<int64_t>{0, 2}));
    }

    // Vacuous-truth quantifiers (0-of-0 hits is TRUE) must keep per-row
    // validity masking even when null_rejecting=true, masking NULL rows 1 & 4
    // while keeping valid empty row 2 true. match_least has no such case: the
    // parser rejects threshold=0.
    const std::vector<std::pair<std::string, std::set<int64_t>>> vacuous = {
        {"match_all(struct_array, $[sub_int] >= 9000)", {2, 3}},
        {"match_most(struct_array, $[sub_int] >= 9000, threshold=0)", {0, 2}},
        {"match_exact(struct_array, $[sub_int] >= 9000, threshold=0)", {0, 2}},
    };
    for (const auto& [expr_str, expected] : vacuous) {
        SCOPED_TRACE(expr_str);
        auto col = eval_expr(expr_str, /*null_rejecting=*/true);
        TargetBitmapView val(col->GetRawData(), 5);
        TargetBitmapView valid(col->GetValidRawData(), 5);
        EXPECT_FALSE(bool(val[1]));
        EXPECT_FALSE(bool(valid[1]));
        EXPECT_FALSE(bool(val[4]));
        EXPECT_FALSE(bool(valid[4]));
        EXPECT_TRUE(bool(val[2]) && bool(valid[2]));
        EXPECT_EQ(RetrieveOffsets(segment.get(), schema, expr_str), expected);
    }
}

namespace {

// A sealed segment over struct_array{tag INT32, v INT64} with ids 0..n-1. Row
// i holds the elements zip(tags[i], values[i]).
SegmentSealedUPtr
BuildTagValueStructSegment(
    const std::shared_ptr<Schema>& schema,
    FieldId id_fid,
    FieldId tag_fid,
    FieldId v_fid,
    const std::vector<boost::container::vector<int32_t>>& tags,
    const std::vector<std::vector<int64_t>>& values) {
    const int64_t row_count = tags.size();
    auto insert_data = std::make_unique<InsertRecordProto>();

    std::vector<int64_t> ids(row_count);
    std::iota(ids.begin(), ids.end(), 0);
    auto id_array = CreateDataArrayFrom(
        ids.data(), nullptr, row_count, schema->operator[](id_fid));
    insert_data->mutable_fields_data()->AddAllocated(id_array.release());

    std::vector<proto::schema::ScalarField> tag_rows(row_count);
    std::vector<proto::schema::ScalarField> value_rows(row_count);
    for (int64_t i = 0; i < row_count; ++i) {
        auto* row_tags = tag_rows[i].mutable_int_data();
        for (const auto tag : tags[i]) {
            row_tags->add_data(tag);
        }
        auto* row_values = value_rows[i].mutable_long_data();
        for (const auto value : values[i]) {
            row_values->add_data(value);
        }
    }
    auto tag_array = CreateDataArrayFrom(
        tag_rows.data(), nullptr, row_count, schema->operator[](tag_fid));
    insert_data->mutable_fields_data()->AddAllocated(tag_array.release());
    auto value_array = CreateDataArrayFrom(
        value_rows.data(), nullptr, row_count, schema->operator[](v_fid));
    insert_data->mutable_fields_data()->AddAllocated(value_array.release());
    insert_data->set_num_rows(row_count);

    GeneratedData generated;
    generated.schema_ = schema;
    generated.raw_ = insert_data.release();
    for (int64_t i = 0; i < row_count; ++i) {
        generated.row_ids_.push_back(i);
        generated.timestamps_.push_back(i);
    }
    return CreateSealedWithFieldDataLoaded(schema, generated);
}

}  // namespace

// The division below throws on INT64_MIN. The arithmetic expression never
// reads the candidate mask, but the mask is what lets PhyMatchFilterExpr and
// an inner AND skip a batch in which the earlier clause left no element. A row
// that clause excluded must not fail the query.
TEST(MatchExprThrowingPredicate, ExcludedRowDoesNotReachRawArithmetic) {
    auto schema = std::make_shared<Schema>();
    const auto id_fid = schema->AddDebugField("id", DataType::INT64);
    schema->set_primary_field_id(id_fid);
    const auto tag_fid =
        schema->AddDebugArrayField("struct_array[tag]", DataType::INT32, false);
    const auto v_fid =
        schema->AddDebugArrayField("struct_array[v]", DataType::INT64, false);

    // Row 0 has no element. Row 1 holds the value that overflows.
    const std::vector<boost::container::vector<int32_t>> tags = {{}, {1}};
    const std::vector<std::vector<int64_t>> values = {
        {}, {std::numeric_limits<int64_t>::min()}};
    auto segment = BuildTagValueStructSegment(
        schema, id_fid, tag_fid, v_fid, tags, values);

    const std::string match = "match_all(struct_array, $[v] / -1 == 0)";
    EXPECT_ANY_THROW(RetrieveOffsets(segment.get(), schema, match));
    EXPECT_EQ(RetrieveOffsets(segment.get(), schema, "id == 0 && " + match),
              (std::set<int64_t>{0}));
}

TEST(MatchExprThrowingPredicate,
     ExcludedRowDoesNotReachArithmeticBehindIndexedTerm) {
    auto schema = std::make_shared<Schema>();
    const auto id_fid = schema->AddDebugField("id", DataType::INT64);
    schema->set_primary_field_id(id_fid);
    const auto tag_fid =
        schema->AddDebugArrayField("struct_array[tag]", DataType::INT32, false);
    const auto v_fid =
        schema->AddDebugArrayField("struct_array[v]", DataType::INT64, false);

    // Only the element of row 1 passes the indexed tag term, and it holds the
    // value that overflows. With row 1 excluded, the inner AND has no element
    // left for the division.
    const std::vector<boost::container::vector<int32_t>> tags = {{2}, {1}};
    const std::vector<std::vector<int64_t>> values = {
        {0}, {std::numeric_limits<int64_t>::min()}};
    auto segment = BuildTagValueStructSegment(
        schema, id_fid, tag_fid, v_fid, tags, values);
    {
        auto index = std::make_unique<index::InvertedIndexTantivy<int32_t>>();
        Config cfg;
        cfg["is_array"] = true;
        cfg["is_nested_index"] = true;
        index->BuildWithRawDataForUT(tags.size(), tags.data(), cfg);
        LoadIndexInfo info{};
        info.field_id = tag_fid.get();
        info.index_params = GenIndexParams(index.get());
        info.cache_index = CreateTestCacheIndex("tag", std::move(index));
        segment->LoadIndex(info);
    }

    const std::string match =
        "match_any(struct_array, $[tag] == 1 && $[v] / -1 == 0)";
    EXPECT_ANY_THROW(RetrieveOffsets(segment.get(), schema, match));
    EXPECT_TRUE(
        RetrieveOffsets(segment.get(), schema, "id == 0 && " + match).empty());
}

TEST(StructElementOffsetsReopen, ConcurrentReadersAreSynchronized) {
    auto schema = std::make_shared<Schema>();
    auto int64_fid = schema->AddDebugField("id", DataType::INT64);
    schema->set_primary_field_id(int64_fid);
    auto base_sub_fid = schema->AddDebugArrayField(
        "base_struct[sub_int]", DataType::INT32, true);
    schema->set_schema_version(1);

    auto segment = CreateGrowingSegment(schema, empty_index_meta);
    std::atomic<bool> stop{false};
    std::atomic<int64_t> missing{0};
    std::vector<std::thread> readers;
    for (int i = 0; i < 4; ++i) {
        readers.emplace_back([&]() {
            while (!stop.load(std::memory_order_relaxed)) {
                if (segment->GetStructElementOffsets(base_sub_fid) == nullptr) {
                    missing.fetch_add(1, std::memory_order_relaxed);
                }
            }
        });
    }

    auto latest_schema = schema;
    for (int version = 2; version <= 32; ++version) {
        auto next_schema = std::make_shared<Schema>(*latest_schema);
        next_schema->AddDebugArrayField(
            "struct_" + std::to_string(version) + "[sub_int]",
            DataType::INT32,
            true);
        next_schema->set_schema_version(version);
        segment->LazyCheckSchema(next_schema, nullptr);
        latest_schema = std::move(next_schema);
    }

    stop.store(true, std::memory_order_relaxed);
    for (auto& reader : readers) {
        reader.join();
    }
    EXPECT_EQ(missing.load(), 0);
}

class SealedMatchExprTest : public ::testing::Test {
 protected:
    void
    SetUp() override {
        // Set batch size to 100 for testing multiple batches
        saved_batch_size_ = EXEC_EVAL_EXPR_BATCH_SIZE.load();
        EXEC_EVAL_EXPR_BATCH_SIZE.store(100);

        // Create schema with struct array sub-fields
        schema_ = std::make_shared<Schema>();
        vec_fid_ = schema_->AddDebugField(
            "vec", DataType::VECTOR_FLOAT, 4, knowhere::metric::L2);
        int64_fid_ = schema_->AddDebugField("id", DataType::INT64);
        schema_->set_primary_field_id(int64_fid_);

        // Add struct array sub-fields with naming convention: struct_name[sub_field]
        sub_str_fid_ = schema_->AddDebugArrayField(
            "struct_array[sub_str]", DataType::VARCHAR, false);
        sub_int_fid_ = schema_->AddDebugArrayField(
            "struct_array[sub_int]", DataType::INT32, false);

        // Generate controlled test data (like MatchExprTest)
        GenerateTestData();

        // Create sealed segment with generated data
        seg_ = CreateSealedWithFieldDataLoaded(schema_, generated_data_);

        // Load nested inverted indexes
        LoadNestedInvertedIndexes();
    }

    void
    TearDown() override {
        // Restore original batch size
        EXEC_EVAL_EXPR_BATCH_SIZE.store(saved_batch_size_);
    }

    void
    GenerateTestData() {
        std::default_random_engine rng(42);
        std::vector<std::string> str_choices = {"aaa", "bbb", "ccc"};
        std::uniform_int_distribution<> str_dist(0, 2);
        std::uniform_int_distribution<> int_dist(50, 150);

        auto insert_data = std::make_unique<InsertRecordProto>();

        // Generate vector field
        std::vector<float> vec_data(N_ * 4);
        std::normal_distribution<float> vec_dist(0, 1);
        for (auto& v : vec_data) {
            v = vec_dist(rng);
        }
        auto vec_array = CreateDataArrayFrom(
            vec_data.data(), nullptr, N_, schema_->operator[](vec_fid_));
        insert_data->mutable_fields_data()->AddAllocated(vec_array.release());

        // Generate id field
        std::vector<int64_t> id_data(N_);
        for (size_t i = 0; i < N_; ++i) {
            id_data[i] = i;
        }
        auto id_array = CreateDataArrayFrom(
            id_data.data(), nullptr, N_, schema_->operator[](int64_fid_));
        insert_data->mutable_fields_data()->AddAllocated(id_array.release());

        // Generate struct_array[sub_str] with limited choices
        std::vector<milvus::proto::schema::ScalarField> sub_str_data(N_);
        sub_str_arrays_.resize(N_);
        for (size_t i = 0; i < N_; ++i) {
            boost::container::vector<std::string> arr;
            for (int j = 0; j < array_len_; ++j) {
                std::string val = str_choices[str_dist(rng)];
                sub_str_data[i].mutable_string_data()->add_data(val);
                arr.push_back(val);
            }
            sub_str_arrays_[i] = std::move(arr);
        }
        auto sub_str_array =
            CreateDataArrayFrom(sub_str_data.data(),
                                nullptr,
                                N_,
                                schema_->operator[](sub_str_fid_));
        insert_data->mutable_fields_data()->AddAllocated(
            sub_str_array.release());

        // Generate struct_array[sub_int] with controlled range
        std::vector<milvus::proto::schema::ScalarField> sub_int_data(N_);
        sub_int_arrays_.resize(N_);
        for (size_t i = 0; i < N_; ++i) {
            boost::container::vector<int32_t> arr;
            for (int j = 0; j < array_len_; ++j) {
                int32_t val = int_dist(rng);
                sub_int_data[i].mutable_int_data()->add_data(val);
                arr.push_back(val);
            }
            sub_int_arrays_[i] = std::move(arr);
        }
        auto sub_int_array =
            CreateDataArrayFrom(sub_int_data.data(),
                                nullptr,
                                N_,
                                schema_->operator[](sub_int_fid_));
        insert_data->mutable_fields_data()->AddAllocated(
            sub_int_array.release());

        insert_data->set_num_rows(N_);

        // Create GeneratedData
        generated_data_.schema_ = schema_;
        generated_data_.raw_ = insert_data.release();
        for (size_t i = 0; i < N_; ++i) {
            generated_data_.row_ids_.push_back(i);
            generated_data_.timestamps_.push_back(i);
        }
    }

    void
    LoadNestedInvertedIndexes() {
        // Load nested index for sub_str field
        {
            auto index =
                std::make_unique<index::InvertedIndexTantivy<std::string>>();
            Config cfg;
            cfg["is_array"] = true;
            cfg["is_nested_index"] = true;
            index->BuildWithRawDataForUT(N_, sub_str_arrays_.data(), cfg);
            LoadIndexInfo info{};
            info.field_id = sub_str_fid_.get();
            info.index_params = GenIndexParams(index.get());
            info.cache_index =
                CreateTestCacheIndex("sub_str", std::move(index));
            seg_->LoadIndex(info);
        }

        // Load nested index for sub_int field
        {
            auto index =
                std::make_unique<index::InvertedIndexTantivy<int32_t>>();
            Config cfg;
            cfg["is_array"] = true;
            cfg["is_nested_index"] = true;
            index->BuildWithRawDataForUT(N_, sub_int_arrays_.data(), cfg);
            LoadIndexInfo info{};
            info.field_id = sub_int_fid_.get();
            info.index_params = GenIndexParams(index.get());
            info.cache_index =
                CreateTestCacheIndex("sub_int", std::move(index));
            seg_->LoadIndex(info);
        }
    }

    // Count elements matching: sub_str == target_str && sub_int > target_int
    int
    CountMatchingElements(int64_t row_idx,
                          const std::string& target_str,
                          int32_t target_int) const {
        int count = 0;
        size_t len = std::min(sub_str_arrays_[row_idx].size(),
                              sub_int_arrays_[row_idx].size());
        for (size_t j = 0; j < len; ++j) {
            bool str_match = (sub_str_arrays_[row_idx][j] == target_str);
            bool int_match = (sub_int_arrays_[row_idx][j] > target_int);
            if (str_match && int_match) {
                ++count;
            }
        }
        return count;
    }

    // Create filter expression with specified match type, count, and target values
    std::string
    CreateSealedFilterExpr(const std::string& match_type,
                           int64_t count,
                           const std::string& target_str,
                           int32_t target_int) {
        std::string predicate = "$[sub_str] == \"" + target_str +
                                "\" && $[sub_int] > " +
                                std::to_string(target_int);

        if (match_type == "MatchAny") {
            return "match_any(struct_array, " + predicate + ")";
        } else if (match_type == "MatchAll") {
            return "match_all(struct_array, " + predicate + ")";
        } else if (match_type == "MatchLeast") {
            return "match_least(struct_array, " + predicate +
                   ", threshold=" + std::to_string(count) + ")";
        } else if (match_type == "MatchMost") {
            return "match_most(struct_array, " + predicate +
                   ", threshold=" + std::to_string(count) + ")";
        } else if (match_type == "MatchExact") {
            return "match_exact(struct_array, " + predicate +
                   ", threshold=" + std::to_string(count) + ")";
        }
        return "";
    }

    // Execute search and return results
    std::unique_ptr<SearchResult>
    ExecuteSealedSearch(const std::string& filter_expr) {
        ScopedSchemaHandle schema_handle(*schema_);
        auto plan_str =
            schema_handle.ParseSearch(filter_expr,          // expression
                                      "vec",                // vector field name
                                      10,                   // topK
                                      "L2",                 // metric_type
                                      R"({"nprobe": 10})",  // search_params
                                      3                     // round_decimal
            );
        auto plan =
            CreateSearchPlanByExpr(schema_, plan_str.data(), plan_str.size());
        EXPECT_NE(plan, nullptr);

        auto num_queries = 1;
        auto ph_group_raw = CreatePlaceholderGroup(num_queries, 4, 1024);
        auto ph_group =
            ParsePlaceholderGroup(plan.get(), ph_group_raw.SerializeAsString());

        return seg_->Search(plan.get(), ph_group.get(), 1L << 63);
    }

    // Verify results based on match type
    using VerifyFunc = std::function<bool(
        int match_count, int element_count, int64_t threshold)>;

    void
    VerifySealedResults(const SearchResult* result,
                        const std::string& match_type_name,
                        int64_t threshold,
                        const std::string& target_str,
                        int32_t target_int,
                        VerifyFunc verify_func) {
        std::cout << "=== " << match_type_name
                  << " Results (Sealed) ===" << std::endl;
        std::cout << "total_nq: " << result->total_nq_ << std::endl;
        std::cout << "unity_topK: " << result->unity_topK_ << std::endl;
        std::cout << "num_results: " << result->seg_offsets_.size()
                  << std::endl;
        std::cout << "query: sub_str == \"" << target_str << "\" && sub_int > "
                  << target_int << std::endl;

        for (int64_t i = 0; i < result->total_nq_; ++i) {
            std::cout << "Query " << i << ":" << std::endl;
            for (int64_t k = 0; k < result->unity_topK_; ++k) {
                int64_t idx = i * result->unity_topK_ + k;
                auto offset = result->seg_offsets_[idx];
                auto distance = result->distances_[idx];

                std::cout << "  [" << k << "] offset=" << offset
                          << ", distance=" << distance;

                if (offset >= 0 && offset < static_cast<int64_t>(N_)) {
                    // Print sub_str array
                    std::cout << ", sub_str=[";
                    const auto& str_arr = sub_str_arrays_[offset];
                    for (size_t j = 0; j < str_arr.size(); ++j) {
                        if (j > 0)
                            std::cout << ",";
                        std::cout << str_arr[j];
                    }
                    std::cout << "]";

                    // Print sub_int array
                    std::cout << ", sub_int=[";
                    const auto& int_arr = sub_int_arrays_[offset];
                    for (size_t j = 0; j < int_arr.size(); ++j) {
                        if (j > 0)
                            std::cout << ",";
                        std::cout << int_arr[j];
                    }
                    std::cout << "]";

                    // Print match_count and verify
                    int match_count =
                        CountMatchingElements(offset, target_str, target_int);
                    bool expected =
                        verify_func(match_count, array_len_, threshold);
                    std::cout << ", match_count=" << match_count;

                    EXPECT_TRUE(expected)
                        << match_type_name << " failed for row " << offset
                        << ": match_count=" << match_count
                        << ", element_count=" << array_len_
                        << ", threshold=" << threshold;
                }
                std::cout << std::endl;
            }
        }
        std::cout << "==============================" << std::endl;
    }

    // Create retrieve filter expression - reuses the sealed filter expression
    std::string
    CreateRetrieveFilterExpr(const std::string& match_type,
                             int64_t count,
                             const std::string& target_str,
                             int32_t target_int) {
        // Same expression format as search filter
        return CreateSealedFilterExpr(
            match_type, count, target_str, target_int);
    }

    // Execute retrieve and return results
    std::unique_ptr<proto::segcore::RetrieveResults>
    ExecuteRetrieve(const std::string& filter_expr) {
        ScopedSchemaHandle schema_handle(*schema_);
        auto plan_str = schema_handle.Parse(filter_expr);
        auto plan =
            CreateRetrievePlanByExpr(schema_, plan_str.data(), plan_str.size());
        EXPECT_NE(plan, nullptr);

        return seg_->Retrieve(
            nullptr, plan.get(), 1L << 63, DEFAULT_MAX_OUTPUT_SIZE, false);
    }

    // Compute expected matching rows
    std::set<int64_t>
    ComputeExpectedRows(const std::string& target_str,
                        int32_t target_int,
                        int64_t threshold,
                        VerifyFunc verify_func) {
        std::set<int64_t> expected;
        for (size_t i = 0; i < N_; ++i) {
            int match_count = CountMatchingElements(i, target_str, target_int);
            if (verify_func(match_count, array_len_, threshold)) {
                expected.insert(static_cast<int64_t>(i));
            }
        }
        return expected;
    }

    // Verify retrieve results - check both precision and recall
    void
    VerifyRetrieveResults(const proto::segcore::RetrieveResults* result,
                          const std::string& match_type_name,
                          int64_t threshold,
                          const std::string& target_str,
                          int32_t target_int,
                          VerifyFunc verify_func) {
        // Compute expected rows
        auto expected_rows =
            ComputeExpectedRows(target_str, target_int, threshold, verify_func);

        // Get actual rows from result
        std::set<int64_t> actual_rows;
        for (const auto& offset : result->offset()) {
            actual_rows.insert(offset);
        }

        std::cout << "=== " << match_type_name
                  << " Retrieve Results ===" << std::endl;
        std::cout << "Expected rows: " << expected_rows.size() << std::endl;
        std::cout << "Actual rows: " << actual_rows.size() << std::endl;

        // Check for false negatives (rows that should be returned but weren't)
        std::vector<int64_t> missing_rows;
        for (auto row : expected_rows) {
            if (actual_rows.find(row) == actual_rows.end()) {
                missing_rows.push_back(row);
            }
        }

        // Check for false positives (rows that shouldn't be returned but were)
        std::vector<int64_t> extra_rows;
        for (auto row : actual_rows) {
            if (expected_rows.find(row) == expected_rows.end()) {
                extra_rows.push_back(row);
            }
        }

        if (!missing_rows.empty()) {
            std::cout << "Missing rows (false negatives): ";
            for (size_t i = 0; i < std::min(missing_rows.size(), size_t(10));
                 ++i) {
                std::cout << missing_rows[i] << " ";
            }
            if (missing_rows.size() > 10)
                std::cout << "... (" << missing_rows.size() << " total)";
            std::cout << std::endl;
        }

        if (!extra_rows.empty()) {
            std::cout << "Extra rows (false positives): ";
            for (size_t i = 0; i < std::min(extra_rows.size(), size_t(10));
                 ++i) {
                std::cout << extra_rows[i] << " ";
            }
            if (extra_rows.size() > 10)
                std::cout << "... (" << extra_rows.size() << " total)";
            std::cout << std::endl;
        }

        EXPECT_TRUE(missing_rows.empty())
            << match_type_name << " has " << missing_rows.size()
            << " false negatives";
        EXPECT_TRUE(extra_rows.empty())
            << match_type_name << " has " << extra_rows.size()
            << " false positives";
        EXPECT_EQ(expected_rows.size(), actual_rows.size())
            << match_type_name << " row count mismatch";

        std::cout << "==============================" << std::endl;
    }

    // Member variables
    std::shared_ptr<Schema> schema_;
    FieldId vec_fid_;
    FieldId int64_fid_;
    FieldId sub_str_fid_;
    FieldId sub_int_fid_;

    std::vector<boost::container::vector<std::string>> sub_str_arrays_;
    std::vector<boost::container::vector<int32_t>> sub_int_arrays_;

    GeneratedData generated_data_;
    SegmentSealedUPtr seg_;

    static constexpr size_t N_ = 1000;
    static constexpr int array_len_ = 5;
    int64_t saved_batch_size_{0};
};

// The pinned sealed read snapshot must yield bit-identical results to the
// per-call segment fallback for the struct-array MatchExpr path. This covers
// ApplyStructRowValidity's per-chunk get_chunk_by_offset / chunk_size reads,
// which go through SegmentChunkReader when pinned.
TEST_F(SealedMatchExprTest, PinnedSnapshotMatchesUnpinnedForMatchExpr) {
    std::string target_str = "aaa";
    int32_t target_int = 100;

    auto filter_expr =
        CreateSealedFilterExpr("MatchAny", 0, target_str, target_int);
    ScopedSchemaHandle schema_handle(*schema_);
    auto plan_str =
        schema_handle.ParseSearch(filter_expr,          // expression
                                  "vec",                // vector field name
                                  10,                   // topK
                                  "L2",                 // metric_type
                                  R"({"nprobe": 10})",  // search_params
                                  3                     // round_decimal
        );
    auto plan =
        CreateSearchPlanByExpr(schema_, plan_str.data(), plan_str.size());
    ASSERT_NE(plan, nullptr);

    // vector search node -> mvcc node -> filter node
    auto filter_node = plan->plan_node_->plannodes_->sources()[0]->sources()[0];
    auto segment_internal = dynamic_cast<SegmentInternalInterface*>(seg_.get());
    ASSERT_NE(segment_internal, nullptr);
    ASSERT_NE(seg_->CaptureReadSnapshot(), nullptr);

    auto unpinned =
        ExecuteQueryExpr(filter_node, segment_internal, N_, MAX_TIMESTAMP);
    auto pinned = ExecuteQueryExpr(
        filter_node, segment_internal, N_, MAX_TIMESTAMP, true);

    ASSERT_EQ(pinned.size(), unpinned.size());
    for (size_t i = 0; i < N_; ++i) {
        EXPECT_EQ(bool(pinned[i]), bool(unpinned[i])) << "row " << i;
    }
    EXPECT_GT(unpinned.count(), 0);
}

// The same pinned/unpinned parity for a nullable struct-array field across two
// chunks. ApplyStructRowValidity must read validity data through the pinned
// snapshot (SegmentChunkReader::ApplyFieldValidData). To make the validity
// write observable, every row holds an empty array and the predicate is
// match_all: an empty array is vacuously true, so the result bitset starts all
// set and only the NULL rows (cleared by ApplyFieldValidData) flip to false.
// Gutting the validity write to a no-op would leave the NULL rows set and fail
// the count assertion below.
TEST_F(SealedMatchExprTest,
       PinnedSnapshotMatchesUnpinnedForNullableStructAcrossChunks) {
    FieldId vec_fid;
    FieldId int64_fid;
    FieldId sub_int_fid;
    auto schema = std::make_shared<Schema>();
    vec_fid = schema->AddDebugField(
        "fakevec", DataType::VECTOR_FLOAT, 4, knowhere::metric::L2);
    int64_fid = schema->AddDebugField("id", DataType::INT64);
    schema->set_primary_field_id(int64_fid);
    sub_int_fid = schema->AddDebugArrayField(
        "struct_array[sub_int]", DataType::INT32, true);

    const std::vector<bool> chunk1_valid = {true, false, true, true, false};
    const std::vector<bool> chunk2_valid = {false, true, true, false, true};

    auto make_dataset = [&](int64_t seed,
                            const std::vector<bool>& valid,
                            const std::vector<std::vector<int32_t>>& rows) {
        const int64_t row_count = valid.size();
        auto insert_data = std::make_unique<InsertRecordProto>();

        std::vector<int64_t> ids(row_count);
        for (int64_t i = 0; i < row_count; ++i) {
            ids[i] = seed + i;
        }
        auto id_array = CreateDataArrayFrom(
            ids.data(), nullptr, row_count, schema->operator[](int64_fid));
        insert_data->mutable_fields_data()->AddAllocated(id_array.release());

        std::vector<float> fakevec(row_count * 4, 1.0F);
        auto vec_array = CreateDataArrayFrom(
            fakevec.data(), nullptr, row_count, schema->operator[](vec_fid));
        insert_data->mutable_fields_data()->AddAllocated(vec_array.release());

        auto* sub_field = insert_data->add_fields_data();
        sub_field->set_field_id(sub_int_fid.get());
        sub_field->set_field_name("struct_array[sub_int]");
        sub_field->set_type(proto::schema::DataType::Array);
        auto* array_data = sub_field->mutable_scalars()->mutable_array_data();
        array_data->set_element_type(proto::schema::DataType::Int32);
        for (auto is_valid : valid) {
            sub_field->add_valid_data(is_valid);
        }
        for (const auto& row : rows) {
            auto* data_row = array_data->add_data();
            for (auto value : row) {
                data_row->mutable_int_data()->add_data(value);
            }
        }
        insert_data->set_num_rows(row_count);

        GeneratedData generated_data;
        generated_data.schema_ = schema;
        generated_data.raw_ = insert_data.release();
        for (int64_t i = 0; i < row_count; ++i) {
            generated_data.row_ids_.push_back(seed + i);
            generated_data.timestamps_.push_back(seed + i);
        }
        return generated_data;
    };

    // Every row holds an empty array. Rows 1 and 4 of chunk 1 are NULL (no
    // elements); rows 0 and 3 of chunk 2 are NULL. match_all on an empty array
    // is vacuously true, so only the NULL rows are dropped by the validity
    // write.
    auto first = make_dataset(100, chunk1_valid, {{}, {}, {}, {}, {}});
    auto second = make_dataset(200, chunk2_valid, {{}, {}, {}, {}, {}});

    auto segment = CreateTwoChunkSealed(schema, first, second);
    ASSERT_NE(segment->CaptureReadSnapshot(), nullptr);

    ScopedSchemaHandle schema_handle(*schema);
    auto plan_str = schema_handle.ParseSearch(
        "match_all(struct_array, $[sub_int] >= 0)",  // expression
        "fakevec",                                   // vector field name
        10,                                          // topK
        "L2",                                        // metric_type
        R"({"nprobe": 10})",                         // search_params
        3                                            // round_decimal
    );
    auto plan =
        CreateSearchPlanByExpr(schema, plan_str.data(), plan_str.size());
    ASSERT_NE(plan, nullptr);

    // vector search node -> mvcc node -> filter node
    auto filter_node = plan->plan_node_->plannodes_->sources()[0]->sources()[0];
    auto segment_internal =
        dynamic_cast<SegmentInternalInterface*>(segment.get());
    ASSERT_NE(segment_internal, nullptr);

    const int64_t total_rows = 10;
    auto unpinned = ExecuteQueryExpr(
        filter_node, segment_internal, total_rows, MAX_TIMESTAMP);
    auto pinned = ExecuteQueryExpr(
        filter_node, segment_internal, total_rows, MAX_TIMESTAMP, true);

    ASSERT_EQ(pinned.size(), unpinned.size());
    for (int64_t i = 0; i < total_rows; ++i) {
        EXPECT_EQ(bool(pinned[i]), bool(unpinned[i])) << "row " << i;
    }
    // Only the non-NULL empty-array rows survive (vacuous match_all truth).
    // Non-NULL rows: 0,2,3 (chunk1) and 1,2,4 (chunk2) -> global 0,2,3,6,7,9.
    EXPECT_EQ(unpinned.count(), 6);
    for (const auto row : {0, 2, 3, 6, 7, 9}) {
        EXPECT_TRUE(unpinned[row]) << "row " << row << " should be valid";
    }
    for (const auto row : {1, 4, 5, 8}) {
        EXPECT_FALSE(unpinned[row]) << "row " << row << " should be NULL";
    }
}

TEST_F(SealedMatchExprTest, MatchAnyWithNestedIndex) {
    // Use fixed query values matching MatchExprTest pattern
    // sub_str has choices {"aaa", "bbb", "ccc"}, each ~1/3 probability
    // sub_int range [50, 150], query > 100 matches ~50%
    // Combined: ~1/6 elements match, with array_len=5, ~0.83 matches per row
    std::string target_str = "aaa";
    int32_t target_int = 100;

    auto filter_expr =
        CreateSealedFilterExpr("MatchAny", 0, target_str, target_int);
    auto result = ExecuteSealedSearch(filter_expr);

    VerifySealedResults(
        result.get(),
        "MatchAny",
        0,
        target_str,
        target_int,
        [](int match_count, int /*element_count*/, int64_t /*threshold*/) {
            // MatchAny: at least one element matches
            return match_count > 0;
        });
}

namespace {
class SequentialIndexGuard : public exec::Expr {
 public:
    explicit SequentialIndexGuard(exec::ExprPtr input)
        : Expr(DataType::BOOL, {std::move(input)}, "index_guard", nullptr) {
    }
    void
    Eval(exec::EvalCtx& ctx, VectorPtr& result) override {
        EXPECT_EQ(ctx.get_offset_input(), nullptr);
        ++calls;
        inputs_[0]->Eval(ctx, result);
    }
    void
    MoveCursor() override {
        ++moves;
        inputs_[0]->MoveCursor();
    }
    // Delegate the actual path decision: every indexed child must decline.
    bool
    CanUseOffsetsForSequentialBatch() override {
        return inputs_[0]->CanUseOffsetsForSequentialBatch();
    }
    bool
    ConsumesBitmapInput() const override {
        return inputs_[0]->ConsumesBitmapInput();
    }
    void
    WaitPrefetch() override {
        ++waits;
        inputs_[0]->WaitPrefetch();
    }
    int calls = 0;
    int moves = 0;
    int waits = 0;
};

class BitmapInputSpyExpr : public exec::Expr {
 public:
    explicit BitmapInputSpyExpr(exec::ExprPtr input)
        : Expr(DataType::BOOL, {std::move(input)}, "bitmap_spy", nullptr) {
    }
    void
    Eval(exec::EvalCtx& ctx, VectorPtr& result) override {
        ++calls;
        masks.push_back(TargetBitmap(ctx.get_bitmap_input()));
        inputs_[0]->Eval(ctx, result);
        if (result != nullptr) {
            batch_sizes.push_back(result->size());
        }
    }
    void
    MoveCursor() override {
        ++moves;
        inputs_[0]->MoveCursor();
    }
    bool
    CanUseOffsetsForSequentialBatch() override {
        return inputs_[0]->CanUseOffsetsForSequentialBatch();
    }
    bool
    ConsumesBitmapInput() const override {
        return inputs_[0]->ConsumesBitmapInput();
    }
    void
    MarkNullRejecting() override {
        inputs_[0]->MarkNullRejecting();
    }
    void
    WaitPrefetch() override {
        inputs_[0]->WaitPrefetch();
    }
    int calls = 0;
    int moves = 0;
    std::vector<int64_t> batch_sizes;
    std::vector<TargetBitmap> masks;
};
}  // namespace

TEST_F(SealedMatchExprTest, ParentCandidatesPreserveNestedIndexExecution) {
    ScopedSchemaHandle handle(*schema_);
    const auto bytes = handle.Parse(
        "match_any(struct_array, $[sub_str] == \"aaa\" && $[sub_int] > 100)");
    auto plan = CreateRetrievePlanByExpr(schema_, bytes.data(), bytes.size());
    auto filter = std::dynamic_pointer_cast<const plan::FilterBitsNode>(
        plan->plan_node_->plannodes_->sources().front());
    ASSERT_NE(filter, nullptr);
    exec::QueryContext query(
        "indexed_candidates", seg_.get(), N_, MAX_TIMESTAMP);
    exec::ExecContext exec(&query);
    exec::ExprSet exprs({filter->filter()}, &exec);
    auto match = exprs.expr(0);
    auto child = match->GetInputsRef().front();
    ASSERT_FALSE(child->GetInputsRef().empty());
    for (const auto& leaf : child->GetInputsRef()) {
        ASSERT_TRUE(leaf->CanUseNestedIndex());
        ASSERT_TRUE(leaf->SupportOffsetInput());
    }
    auto guard = std::make_shared<SequentialIndexGuard>(child);
    match->GetInputsRef()[0] = guard;
    exec::EvalCtx ctx(&exec);
    for (size_t start = 0; start < N_; start += 100) {
        TargetBitmap parent(100, true);
        switch ((start / 100) % 4) {
            case 0:
                parent[0] = false;
                break;  // 99% selected
            case 1:
                parent.reset();
                parent[17] = true;
                break;  // 1%
            case 2:
                break;  // all selected after a sparse batch
            case 3:
                parent.reset();
                break;
        }
        ctx.set_bitmap_input(parent.view());
        VectorPtr result;
        match->Eval(ctx, result);
        const auto col = std::dynamic_pointer_cast<ColumnVector>(result);
        ASSERT_NE(col, nullptr);
        TargetBitmapView data(col->GetRawData(), col->size());
        for (size_t i = 0; i < 100; ++i) {
            if (parent[i]) {
                EXPECT_EQ(bool(data[i]),
                          CountMatchingElements(start + i, "aaa", 100) > 0);
            }
        }
    }
    EXPECT_EQ(guard->calls, N_ / 100 - N_ / 400);
    EXPECT_EQ(guard->moves, N_ / 400);
}

TEST_F(SealedMatchExprTest, NoCandidatesSkipRealNestedIndexThenResume) {
    ScopedSchemaHandle handle(*schema_);
    const auto bytes = handle.Parse(
        "match_any(struct_array, $[sub_str] == \"aaa\" && $[sub_int] > 100)");
    auto plan = CreateRetrievePlanByExpr(schema_, bytes.data(), bytes.size());
    auto filter = std::dynamic_pointer_cast<const plan::FilterBitsNode>(
        plan->plan_node_->plannodes_->sources().front());
    exec::QueryContext query("skip_index", seg_.get(), N_, MAX_TIMESTAMP);
    exec::ExecContext exec(&query);
    exec::ExprSet exprs({filter->filter()}, &exec);
    auto match = exprs.expr(0);
    auto child = match->GetInputsRef()[0];
    auto guard = std::make_shared<SequentialIndexGuard>(child);
    match->GetInputsRef()[0] = guard;
    exec::EvalCtx ctx(&exec);
    ctx.set_bitmap_input(TargetBitmap(100, false));
    VectorPtr result;
    match->Eval(ctx, result);
    EXPECT_EQ(guard->calls, 0);
    EXPECT_EQ(guard->waits, 0);
    EXPECT_EQ(guard->moves, 1);
    ctx.clear_bitmap_input();
    match->Eval(ctx, result);
    auto col = std::dynamic_pointer_cast<ColumnVector>(result);
    ASSERT_NE(col, nullptr);
    ASSERT_EQ(col->size(), 100);
    TargetBitmapView bits(col->GetRawData(), 100);
    for (int i = 0; i < 100; ++i) {
        EXPECT_EQ(bool(bits[i]),
                  CountMatchingElements(100 + i, "aaa", 100) > 0);
    }
    EXPECT_EQ(guard->calls, 1);
}

TEST_F(SealedMatchExprTest, IndexedChildSkipsBitmapProjectionAndStaysBatched) {
    ScopedSchemaHandle handle(*schema_);

    // 1. Exact scalar-indexed child skips element candidate expansion for
    //    partial candidates and still short-circuits candidates.none()
    //    batches. The expression stays batched, so that skip is kept.
    {
        const auto bytes = handle.Parse(
            "match_any(struct_array, $[sub_str] == \"aaa\" && $[sub_int] > "
            "100)");
        auto plan =
            CreateRetrievePlanByExpr(schema_, bytes.data(), bytes.size());
        auto filter = std::dynamic_pointer_cast<const plan::FilterBitsNode>(
            plan->plan_node_->plannodes_->sources().front());
        ASSERT_NE(filter, nullptr);
        exec::QueryContext query(
            "indexed_skip_bitmap", seg_.get(), N_, MAX_TIMESTAMP);
        exec::ExecContext exec(&query);
        exec::ExprSet exprs({filter->filter()}, &exec, /*null_rejecting=*/true);
        auto match = exprs.expr(0);
        auto spy =
            std::make_shared<BitmapInputSpyExpr>(match->GetInputsRef()[0]);
        match->GetInputsRef()[0] = spy;

        EXPECT_FALSE(match->CanExecuteAllAtOnce());
        EXPECT_FALSE(exprs.CanExecuteAllAtOnce());
        exec::EvalCtx ctx(&exec);
        for (size_t start = 0; start < N_; start += 100) {
            TargetBitmap parent(100, false);
            if ((start / 100) % 2 == 0) {
                for (size_t i = 0; i < 100; i += 3) {
                    parent[i] = true;
                }
            }
            ctx.set_bitmap_input(parent.view());
            VectorPtr result;
            match->Eval(ctx, result);
            auto col = std::dynamic_pointer_cast<ColumnVector>(result);
            ASSERT_NE(col, nullptr);
            TargetBitmapView data(col->GetRawData(), col->size());
            // Rows outside the parent mask are unspecified; the parent
            // conjunction re-masks them.
            for (size_t i = 0; i < 100; ++i) {
                if (parent[i]) {
                    EXPECT_EQ(bool(data[i]),
                              CountMatchingElements(start + i, "aaa", 100) > 0);
                }
            }
        }
        EXPECT_EQ(spy->calls, static_cast<int>(N_ / 200));
        EXPECT_EQ(spy->moves, static_cast<int>(N_ / 200));
        for (const auto& mask : spy->masks) {
            EXPECT_TRUE(mask.empty());
        }
    }

    // 2. A conjunction with an indexed MATCH stays batched, although its
    //    other input can run all at once.
    {
        const auto bytes = handle.Parse(
            "match_any(struct_array, $[sub_str] == \"aaa\" && $[sub_int] > "
            "100)");
        auto plan =
            CreateRetrievePlanByExpr(schema_, bytes.data(), bytes.size());
        auto filter = std::dynamic_pointer_cast<const plan::FilterBitsNode>(
            plan->plan_node_->plannodes_->sources().front());
        ASSERT_NE(filter, nullptr);
        exec::QueryContext query(
            "indexed_conjunct_batched", seg_.get(), N_, MAX_TIMESTAMP);
        exec::ExecContext exec(&query);
        exec::ExprSet exprs({filter->filter()}, &exec, /*null_rejecting=*/true);
        auto match = exprs.expr(0);
        auto spy =
            std::make_shared<BitmapInputSpyExpr>(match->GetInputsRef()[0]);
        match->GetInputsRef()[0] = spy;

        auto always_true = std::make_shared<expr::AlwaysTrueExpr>();
        exec::PhyConjunctFilterExpr conj(
            {std::make_shared<exec::PhyAlwaysTrueExpr>(
                 std::vector<exec::ExprPtr>{},
                 always_true,
                 "AlwaysTrue",
                 nullptr,
                 seg_.get(),
                 N_,
                 100),
             match},
            /*is_and=*/true,
            nullptr);
        conj.MarkNullRejecting();
        ASSERT_TRUE(conj.GetInputsRef()[0]->CanExecuteAllAtOnce());
        ASSERT_FALSE(conj.CanExecuteAllAtOnce());

        exec::EvalCtx ctx(&exec);
        for (size_t start = 0; start < N_; start += 100) {
            VectorPtr result;
            conj.Eval(ctx, result);
            auto col = std::dynamic_pointer_cast<ColumnVector>(result);
            ASSERT_NE(col, nullptr);
            ASSERT_EQ(col->size(), 100);
            TargetBitmapView bits(col->GetRawData(), col->size());
            for (size_t i = 0; i < 100; ++i) {
                EXPECT_EQ(bool(bits[i]),
                          CountMatchingElements(start + i, "aaa", 100) > 0);
            }
        }
        EXPECT_EQ(spy->calls, static_cast<int>(N_ / 100));
    }

    // 3. Pattern-match subtrees still consume bitmap_input, even with a
    //    scalar index loaded.
    {
        const auto bytes =
            handle.Parse("match_any(struct_array, $[sub_str] like \"aa%\")");
        auto plan =
            CreateRetrievePlanByExpr(schema_, bytes.data(), bytes.size());
        auto filter = std::dynamic_pointer_cast<const plan::FilterBitsNode>(
            plan->plan_node_->plannodes_->sources().front());
        ASSERT_NE(filter, nullptr);
        exec::QueryContext query(
            "pattern_keeps_bitmap", seg_.get(), N_, MAX_TIMESTAMP);
        exec::ExecContext exec(&query);
        exec::ExprSet exprs({filter->filter()}, &exec, /*null_rejecting=*/true);
        auto match = exprs.expr(0);
        auto spy =
            std::make_shared<BitmapInputSpyExpr>(match->GetInputsRef()[0]);
        match->GetInputsRef()[0] = spy;

        exec::EvalCtx ctx(&exec);
        TargetBitmap parent(100, false);
        for (size_t i = 0; i < 100; i += 2) {
            parent[i] = true;
        }
        ctx.set_bitmap_input(parent.view());
        VectorPtr result;
        match->Eval(ctx, result);
        ASSERT_EQ(spy->masks.size(), 1);
        EXPECT_FALSE(spy->masks[0].empty());
    }
}

TEST_F(SealedMatchExprTest, NonElementNullableNullExprStaysOnRawData) {
    ScopedSchemaHandle handle(*schema_);
    const auto bytes =
        handle.Parse("match_any(struct_array, $[sub_int] IS NULL)");
    auto plan = CreateRetrievePlanByExpr(schema_, bytes.data(), bytes.size());
    auto filter = std::dynamic_pointer_cast<const plan::FilterBitsNode>(
        plan->plan_node_->plannodes_->sources().front());
    ASSERT_NE(filter, nullptr);
    exec::QueryContext query("non_elem_null", seg_.get(), N_, MAX_TIMESTAMP);
    exec::ExecContext exec(&query);
    exec::ExprSet exprs({filter->filter()}, &exec);
    auto match = exprs.expr(0);
    ASSERT_EQ(match->GetInputsRef().size(), 1);
    auto leaf = match->GetInputsRef().front();
    auto* seg_expr = dynamic_cast<exec::SegmentExpr*>(leaf.get());
    ASSERT_NE(seg_expr, nullptr);
    EXPECT_FALSE(leaf->CanUseNestedIndex());
    EXPECT_EQ(seg_expr->GetExecPath(), exec::ExprExecPath::RawData);
}

TEST_F(SealedMatchExprTest, MatchAllWithNestedIndex) {
    std::string target_str = "aaa";
    int32_t target_int = 100;

    auto filter_expr =
        CreateSealedFilterExpr("MatchAll", 0, target_str, target_int);
    auto result = ExecuteSealedSearch(filter_expr);

    VerifySealedResults(
        result.get(),
        "MatchAll",
        0,
        target_str,
        target_int,
        [](int match_count, int element_count, int64_t /*threshold*/) {
            // MatchAll: all elements must match
            return match_count == element_count;
        });
}

TEST_F(SealedMatchExprTest, MatchLeastWithNestedIndex) {
    const int64_t threshold = 2;
    std::string target_str = "aaa";
    int32_t target_int = 100;

    auto filter_expr =
        CreateSealedFilterExpr("MatchLeast", threshold, target_str, target_int);
    auto result = ExecuteSealedSearch(filter_expr);

    VerifySealedResults(
        result.get(),
        "MatchLeast(2)",
        threshold,
        target_str,
        target_int,
        [](int match_count, int /*element_count*/, int64_t threshold) {
            // MatchLeast: at least N elements match
            return match_count >= threshold;
        });
}

TEST_F(SealedMatchExprTest, MatchMostWithNestedIndex) {
    const int64_t threshold = 3;
    std::string target_str = "aaa";
    int32_t target_int = 100;

    auto filter_expr =
        CreateSealedFilterExpr("MatchMost", threshold, target_str, target_int);
    auto result = ExecuteSealedSearch(filter_expr);

    VerifySealedResults(
        result.get(),
        "MatchMost(3)",
        threshold,
        target_str,
        target_int,
        [](int match_count, int /*element_count*/, int64_t threshold) {
            // MatchMost: at most N elements match
            return match_count <= threshold;
        });
}

TEST_F(SealedMatchExprTest, MatchExactWithNestedIndex) {
    const int64_t threshold = 1;
    std::string target_str = "aaa";
    int32_t target_int = 100;

    auto filter_expr =
        CreateSealedFilterExpr("MatchExact", threshold, target_str, target_int);
    auto result = ExecuteSealedSearch(filter_expr);

    VerifySealedResults(
        result.get(),
        "MatchExact(1)",
        threshold,
        target_str,
        target_int,
        [](int match_count, int /*element_count*/, int64_t threshold) {
            // MatchExact: exactly N elements match
            return match_count == threshold;
        });
}

// Test fixture for sealed segment WITHOUT any nested index (brute force scan)
class SealedMatchExprTestNoIndex : public SealedMatchExprTest {
 protected:
    void
    SetUp() override {
        // Set batch size to 100 for testing multiple batches
        saved_batch_size_ = EXEC_EVAL_EXPR_BATCH_SIZE.load();
        EXEC_EVAL_EXPR_BATCH_SIZE.store(100);

        // Create schema with struct array sub-fields
        schema_ = std::make_shared<Schema>();
        vec_fid_ = schema_->AddDebugField(
            "vec", DataType::VECTOR_FLOAT, 4, knowhere::metric::L2);
        int64_fid_ = schema_->AddDebugField("id", DataType::INT64);
        schema_->set_primary_field_id(int64_fid_);

        sub_str_fid_ = schema_->AddDebugArrayField(
            "struct_array[sub_str]", DataType::VARCHAR, false);
        sub_int_fid_ = schema_->AddDebugArrayField(
            "struct_array[sub_int]", DataType::INT32, false);

        GenerateTestData();

        // Create sealed segment WITHOUT loading any index
        seg_ = CreateSealedWithFieldDataLoaded(schema_, generated_data_);
        // No LoadNestedInvertedIndexes() call - brute force path
    }
};

TEST_F(SealedMatchExprTestNoIndex, MatchAnyNoIndex) {
    std::string target_str = "aaa";
    int32_t target_int = 100;

    auto filter_expr =
        CreateSealedFilterExpr("MatchAny", 0, target_str, target_int);
    auto result = ExecuteSealedSearch(filter_expr);

    VerifySealedResults(
        result.get(),
        "MatchAny (No Index)",
        0,
        target_str,
        target_int,
        [](int match_count, int /*element_count*/, int64_t /*threshold*/) {
            return match_count > 0;
        });
}

TEST_F(SealedMatchExprTestNoIndex, MatchAllNoIndex) {
    std::string target_str = "aaa";
    int32_t target_int = 100;

    auto filter_expr =
        CreateSealedFilterExpr("MatchAll", 0, target_str, target_int);
    auto result = ExecuteSealedSearch(filter_expr);

    VerifySealedResults(
        result.get(),
        "MatchAll (No Index)",
        0,
        target_str,
        target_int,
        [](int match_count, int element_count, int64_t /*threshold*/) {
            return match_count == element_count;
        });
}

TEST_F(SealedMatchExprTestNoIndex, MatchLeastNoIndex) {
    const int64_t threshold = 2;
    std::string target_str = "aaa";
    int32_t target_int = 100;

    auto filter_expr =
        CreateSealedFilterExpr("MatchLeast", threshold, target_str, target_int);
    auto result = ExecuteSealedSearch(filter_expr);

    VerifySealedResults(
        result.get(),
        "MatchLeast(2) (No Index)",
        threshold,
        target_str,
        target_int,
        [](int match_count, int /*element_count*/, int64_t threshold) {
            return match_count >= threshold;
        });
}

TEST_F(SealedMatchExprTestNoIndex, MatchMostNoIndex) {
    const int64_t threshold = 3;
    std::string target_str = "aaa";
    int32_t target_int = 100;

    auto filter_expr =
        CreateSealedFilterExpr("MatchMost", threshold, target_str, target_int);
    auto result = ExecuteSealedSearch(filter_expr);

    VerifySealedResults(
        result.get(),
        "MatchMost(3) (No Index)",
        threshold,
        target_str,
        target_int,
        [](int match_count, int /*element_count*/, int64_t threshold) {
            return match_count <= threshold;
        });
}

TEST_F(SealedMatchExprTestNoIndex, MatchExactNoIndex) {
    const int64_t threshold = 1;
    std::string target_str = "aaa";
    int32_t target_int = 100;

    auto filter_expr =
        CreateSealedFilterExpr("MatchExact", threshold, target_str, target_int);
    auto result = ExecuteSealedSearch(filter_expr);

    VerifySealedResults(
        result.get(),
        "MatchExact(1) (No Index)",
        threshold,
        target_str,
        target_int,
        [](int match_count, int /*element_count*/, int64_t threshold) {
            return match_count == threshold;
        });
}

TEST_F(SealedMatchExprTestNoIndex, RawDataChildKeepsBitmapInput) {
    ScopedSchemaHandle handle(*schema_);
    const auto bytes = handle.Parse(
        "match_any(struct_array, $[sub_str] == \"aaa\" && $[sub_int] > 100)");
    auto plan = CreateRetrievePlanByExpr(schema_, bytes.data(), bytes.size());
    auto filter = std::dynamic_pointer_cast<const plan::FilterBitsNode>(
        plan->plan_node_->plannodes_->sources().front());
    ASSERT_NE(filter, nullptr);
    exec::QueryContext query("raw_keeps_bitmap", seg_.get(), N_, MAX_TIMESTAMP);
    exec::ExecContext exec(&query);
    exec::ExprSet exprs({filter->filter()}, &exec, /*null_rejecting=*/true);
    auto match = exprs.expr(0);
    auto spy = std::make_shared<BitmapInputSpyExpr>(match->GetInputsRef()[0]);
    match->GetInputsRef()[0] = spy;

    exec::EvalCtx ctx(&exec);
    TargetBitmap parent(100, false);
    for (size_t i = 0; i < 100; i += 2) {
        parent[i] = true;
    }
    ctx.set_bitmap_input(parent.view());
    VectorPtr result;
    match->Eval(ctx, result);
    ASSERT_EQ(spy->masks.size(), 1);
    EXPECT_FALSE(spy->masks[0].empty());
    auto col = std::dynamic_pointer_cast<ColumnVector>(result);
    ASSERT_NE(col, nullptr);
    TargetBitmapView bits(col->GetRawData(), col->size());
    for (size_t i = 0; i < 100; ++i) {
        if (parent[i]) {
            EXPECT_EQ(bool(bits[i]), CountMatchingElements(i, "aaa", 100) > 0);
        } else {
            EXPECT_FALSE(bool(bits[i]));
        }
    }
}

// Test fixture for sealed segment with PARTIAL index
// (one field has index, another doesn't)
class SealedMatchExprTestPartialIndex : public SealedMatchExprTest {
 protected:
    void
    SetUp() override {
        saved_batch_size_ = EXEC_EVAL_EXPR_BATCH_SIZE.load();
        EXEC_EVAL_EXPR_BATCH_SIZE.store(100);

        schema_ = std::make_shared<Schema>();
        vec_fid_ = schema_->AddDebugField(
            "vec", DataType::VECTOR_FLOAT, 4, knowhere::metric::L2);
        int64_fid_ = schema_->AddDebugField("id", DataType::INT64);
        schema_->set_primary_field_id(int64_fid_);

        sub_str_fid_ = schema_->AddDebugArrayField(
            "struct_array[sub_str]", DataType::VARCHAR, false);
        sub_int_fid_ = schema_->AddDebugArrayField(
            "struct_array[sub_int]", DataType::INT32, false);

        GenerateTestData();

        seg_ = CreateSealedWithFieldDataLoaded(schema_, generated_data_);

        // Only load index for sub_str field, NOT for sub_int
        LoadPartialIndex();
    }

    void
    LoadPartialIndex() {
        // Only load nested index for sub_str field
        auto index =
            std::make_unique<index::InvertedIndexTantivy<std::string>>();
        Config cfg;
        cfg["is_array"] = true;
        cfg["is_nested_index"] = true;
        index->BuildWithRawDataForUT(N_, sub_str_arrays_.data(), cfg);
        LoadIndexInfo info{};
        info.field_id = sub_str_fid_.get();
        info.index_params = GenIndexParams(index.get());
        info.cache_index = CreateTestCacheIndex("sub_str", std::move(index));
        seg_->LoadIndex(info);
        // sub_int field has NO index - will use brute force
    }
};

TEST_F(SealedMatchExprTestPartialIndex, MatchAnyPartialIndex) {
    std::string target_str = "aaa";
    int32_t target_int = 100;

    auto filter_expr =
        CreateSealedFilterExpr("MatchAny", 0, target_str, target_int);
    auto result = ExecuteSealedSearch(filter_expr);

    VerifySealedResults(
        result.get(),
        "MatchAny (Partial Index: sub_str only)",
        0,
        target_str,
        target_int,
        [](int match_count, int /*element_count*/, int64_t /*threshold*/) {
            return match_count > 0;
        });
}

TEST_F(SealedMatchExprTestPartialIndex, MatchAllPartialIndex) {
    std::string target_str = "aaa";
    int32_t target_int = 100;

    auto filter_expr =
        CreateSealedFilterExpr("MatchAll", 0, target_str, target_int);
    auto result = ExecuteSealedSearch(filter_expr);

    VerifySealedResults(
        result.get(),
        "MatchAll (Partial Index: sub_str only)",
        0,
        target_str,
        target_int,
        [](int match_count, int element_count, int64_t /*threshold*/) {
            return match_count == element_count;
        });
}

TEST_F(SealedMatchExprTestPartialIndex, MatchLeastPartialIndex) {
    const int64_t threshold = 2;
    std::string target_str = "aaa";
    int32_t target_int = 100;

    auto filter_expr =
        CreateSealedFilterExpr("MatchLeast", threshold, target_str, target_int);
    auto result = ExecuteSealedSearch(filter_expr);

    VerifySealedResults(
        result.get(),
        "MatchLeast(2) (Partial Index: sub_str only)",
        threshold,
        target_str,
        target_int,
        [](int match_count, int /*element_count*/, int64_t threshold) {
            return match_count >= threshold;
        });
}

TEST_F(SealedMatchExprTestPartialIndex, MatchMostPartialIndex) {
    const int64_t threshold = 3;
    std::string target_str = "aaa";
    int32_t target_int = 100;

    auto filter_expr =
        CreateSealedFilterExpr("MatchMost", threshold, target_str, target_int);
    auto result = ExecuteSealedSearch(filter_expr);

    VerifySealedResults(
        result.get(),
        "MatchMost(3) (Partial Index: sub_str only)",
        threshold,
        target_str,
        target_int,
        [](int match_count, int /*element_count*/, int64_t threshold) {
            return match_count <= threshold;
        });
}

TEST_F(SealedMatchExprTestPartialIndex, MatchExactPartialIndex) {
    const int64_t threshold = 1;
    std::string target_str = "aaa";
    int32_t target_int = 100;

    auto filter_expr =
        CreateSealedFilterExpr("MatchExact", threshold, target_str, target_int);
    auto result = ExecuteSealedSearch(filter_expr);

    VerifySealedResults(
        result.get(),
        "MatchExact(1) (Partial Index: sub_str only)",
        threshold,
        target_str,
        target_int,
        [](int match_count, int /*element_count*/, int64_t threshold) {
            return match_count == threshold;
        });
}

// ==================== Retrieve Tests ====================
// These tests verify that ALL matching rows are returned (no false negatives)
// and no non-matching rows are returned (no false positives)

TEST_F(SealedMatchExprTest, RetrieveMatchAnyWithIndex) {
    std::string target_str = "aaa";
    int32_t target_int = 100;

    auto filter_expr =
        CreateRetrieveFilterExpr("MatchAny", 0, target_str, target_int);
    auto result = ExecuteRetrieve(filter_expr);

    VerifyRetrieveResults(
        result.get(),
        "Retrieve MatchAny (With Index)",
        0,
        target_str,
        target_int,
        [](int match_count, int /*element_count*/, int64_t /*threshold*/) {
            return match_count > 0;
        });
}

TEST_F(SealedMatchExprTest, RetrieveMatchAnyOverflowWithIndex) {
    auto result =
        ExecuteRetrieve("match_any(struct_array, $[sub_int] == 2147483648)");
    ASSERT_NE(result, nullptr);
    EXPECT_EQ(result->offset_size(), 0);
}

TEST_F(SealedMatchExprTest, OverflowShortcutWithIndexFollowsMovedCursor) {
    // With 128-row batches, the numeric predicate skips Match evaluation for
    // the first seven batches.  The overflow shortcut is evaluated only for
    // the final 104 rows, after its cursor has been advanced via MoveCursor().
    EXEC_EVAL_EXPR_BATCH_SIZE.store(128);

    for (const auto& predicate : {
             "$[sub_int] == 2147483648",
             "2147483648 < $[sub_int] < 2147483649",
         }) {
        auto result = ExecuteRetrieve("id >= 896 && match_any(struct_array, " +
                                      std::string(predicate) + ")");
        ASSERT_NE(result, nullptr);
        EXPECT_EQ(result->offset_size(), 0);
    }
}

TEST_F(SealedMatchExprTest, RetrieveMatchAllWithIndex) {
    std::string target_str = "aaa";
    int32_t target_int = 100;

    auto filter_expr =
        CreateRetrieveFilterExpr("MatchAll", 0, target_str, target_int);
    auto result = ExecuteRetrieve(filter_expr);

    VerifyRetrieveResults(
        result.get(),
        "Retrieve MatchAll (With Index)",
        0,
        target_str,
        target_int,
        [](int match_count, int element_count, int64_t /*threshold*/) {
            return match_count == element_count;
        });
}

TEST_F(SealedMatchExprTest, RetrieveMatchLeastWithIndex) {
    const int64_t threshold = 2;
    std::string target_str = "aaa";
    int32_t target_int = 100;

    auto filter_expr = CreateRetrieveFilterExpr(
        "MatchLeast", threshold, target_str, target_int);
    auto result = ExecuteRetrieve(filter_expr);

    VerifyRetrieveResults(
        result.get(),
        "Retrieve MatchLeast(2) (With Index)",
        threshold,
        target_str,
        target_int,
        [](int match_count, int /*element_count*/, int64_t threshold) {
            return match_count >= threshold;
        });
}

TEST_F(SealedMatchExprTest, RetrieveMatchMostWithIndex) {
    const int64_t threshold = 3;
    std::string target_str = "aaa";
    int32_t target_int = 100;

    auto filter_expr = CreateRetrieveFilterExpr(
        "MatchMost", threshold, target_str, target_int);
    auto result = ExecuteRetrieve(filter_expr);

    VerifyRetrieveResults(
        result.get(),
        "Retrieve MatchMost(3) (With Index)",
        threshold,
        target_str,
        target_int,
        [](int match_count, int /*element_count*/, int64_t threshold) {
            return match_count <= threshold;
        });
}

TEST_F(SealedMatchExprTest, RetrieveMatchExactWithIndex) {
    const int64_t threshold = 1;
    std::string target_str = "aaa";
    int32_t target_int = 100;

    auto filter_expr = CreateRetrieveFilterExpr(
        "MatchExact", threshold, target_str, target_int);
    auto result = ExecuteRetrieve(filter_expr);

    VerifyRetrieveResults(
        result.get(),
        "Retrieve MatchExact(1) (With Index)",
        threshold,
        target_str,
        target_int,
        [](int match_count, int /*element_count*/, int64_t threshold) {
            return match_count == threshold;
        });
}

TEST_F(SealedMatchExprTestNoIndex, RetrieveMatchAnyNoIndex) {
    std::string target_str = "aaa";
    int32_t target_int = 100;

    auto filter_expr =
        CreateRetrieveFilterExpr("MatchAny", 0, target_str, target_int);
    auto result = ExecuteRetrieve(filter_expr);

    VerifyRetrieveResults(
        result.get(),
        "Retrieve MatchAny (No Index)",
        0,
        target_str,
        target_int,
        [](int match_count, int /*element_count*/, int64_t /*threshold*/) {
            return match_count > 0;
        });
}

TEST_F(SealedMatchExprTestNoIndex, RetrieveMatchAllNoIndex) {
    std::string target_str = "aaa";
    int32_t target_int = 100;

    auto filter_expr =
        CreateRetrieveFilterExpr("MatchAll", 0, target_str, target_int);
    auto result = ExecuteRetrieve(filter_expr);

    VerifyRetrieveResults(
        result.get(),
        "Retrieve MatchAll (No Index)",
        0,
        target_str,
        target_int,
        [](int match_count, int element_count, int64_t /*threshold*/) {
            return match_count == element_count;
        });
}

TEST_F(SealedMatchExprTestNoIndex, RetrieveMatchLeastNoIndex) {
    const int64_t threshold = 2;
    std::string target_str = "aaa";
    int32_t target_int = 100;

    auto filter_expr = CreateRetrieveFilterExpr(
        "MatchLeast", threshold, target_str, target_int);
    auto result = ExecuteRetrieve(filter_expr);

    VerifyRetrieveResults(
        result.get(),
        "Retrieve MatchLeast(2) (No Index)",
        threshold,
        target_str,
        target_int,
        [](int match_count, int /*element_count*/, int64_t threshold) {
            return match_count >= threshold;
        });
}

TEST_F(SealedMatchExprTestNoIndex, RetrieveMatchMostNoIndex) {
    const int64_t threshold = 3;
    std::string target_str = "aaa";
    int32_t target_int = 100;

    auto filter_expr = CreateRetrieveFilterExpr(
        "MatchMost", threshold, target_str, target_int);
    auto result = ExecuteRetrieve(filter_expr);

    VerifyRetrieveResults(
        result.get(),
        "Retrieve MatchMost(3) (No Index)",
        threshold,
        target_str,
        target_int,
        [](int match_count, int /*element_count*/, int64_t threshold) {
            return match_count <= threshold;
        });
}

TEST_F(SealedMatchExprTestNoIndex, RetrieveMatchExactNoIndex) {
    const int64_t threshold = 1;
    std::string target_str = "aaa";
    int32_t target_int = 100;

    auto filter_expr = CreateRetrieveFilterExpr(
        "MatchExact", threshold, target_str, target_int);
    auto result = ExecuteRetrieve(filter_expr);

    VerifyRetrieveResults(
        result.get(),
        "Retrieve MatchExact(1) (No Index)",
        threshold,
        target_str,
        target_int,
        [](int match_count, int /*element_count*/, int64_t threshold) {
            return match_count == threshold;
        });
}

TEST_F(SealedMatchExprTestPartialIndex, RetrieveMatchAnyPartialIndex) {
    std::string target_str = "aaa";
    int32_t target_int = 100;

    auto filter_expr =
        CreateRetrieveFilterExpr("MatchAny", 0, target_str, target_int);
    auto result = ExecuteRetrieve(filter_expr);

    VerifyRetrieveResults(
        result.get(),
        "Retrieve MatchAny (Partial Index)",
        0,
        target_str,
        target_int,
        [](int match_count, int /*element_count*/, int64_t /*threshold*/) {
            return match_count > 0;
        });
}

TEST_F(SealedMatchExprTestPartialIndex, RetrieveMatchAllPartialIndex) {
    std::string target_str = "aaa";
    int32_t target_int = 100;

    auto filter_expr =
        CreateRetrieveFilterExpr("MatchAll", 0, target_str, target_int);
    auto result = ExecuteRetrieve(filter_expr);

    VerifyRetrieveResults(
        result.get(),
        "Retrieve MatchAll (Partial Index)",
        0,
        target_str,
        target_int,
        [](int match_count, int element_count, int64_t /*threshold*/) {
            return match_count == element_count;
        });
}

TEST_F(SealedMatchExprTestPartialIndex, RetrieveMatchLeastPartialIndex) {
    const int64_t threshold = 2;
    std::string target_str = "aaa";
    int32_t target_int = 100;

    auto filter_expr = CreateRetrieveFilterExpr(
        "MatchLeast", threshold, target_str, target_int);
    auto result = ExecuteRetrieve(filter_expr);

    VerifyRetrieveResults(
        result.get(),
        "Retrieve MatchLeast(2) (Partial Index)",
        threshold,
        target_str,
        target_int,
        [](int match_count, int /*element_count*/, int64_t threshold) {
            return match_count >= threshold;
        });
}

TEST_F(SealedMatchExprTestPartialIndex, RetrieveMatchMostPartialIndex) {
    const int64_t threshold = 3;
    std::string target_str = "aaa";
    int32_t target_int = 100;

    auto filter_expr = CreateRetrieveFilterExpr(
        "MatchMost", threshold, target_str, target_int);
    auto result = ExecuteRetrieve(filter_expr);

    VerifyRetrieveResults(
        result.get(),
        "Retrieve MatchMost(3) (Partial Index)",
        threshold,
        target_str,
        target_int,
        [](int match_count, int /*element_count*/, int64_t threshold) {
            return match_count <= threshold;
        });
}

TEST_F(SealedMatchExprTestPartialIndex, RetrieveMatchExactPartialIndex) {
    const int64_t threshold = 1;
    std::string target_str = "aaa";
    int32_t target_int = 100;

    auto filter_expr = CreateRetrieveFilterExpr(
        "MatchExact", threshold, target_str, target_int);
    auto result = ExecuteRetrieve(filter_expr);

    VerifyRetrieveResults(
        result.get(),
        "Retrieve MatchExact(1) (Partial Index)",
        threshold,
        target_str,
        target_int,
        [](int match_count, int /*element_count*/, int64_t threshold) {
            return match_count == threshold;
        });
}

TEST_F(SealedMatchExprTestNoIndex, OverflowShortcutWithOffsetInput) {
    exec::OffsetVector offsets = {1, 123, 999};

    auto evaluate = [&](const std::string& filter) {
        ScopedSchemaHandle schema_handle(*schema_);
        auto plan_str = schema_handle.ParseSearch(
            filter, "vec", 10, "L2", R"({"nprobe": 10})", 3);
        auto plan =
            CreateSearchPlanByExpr(schema_, plan_str.data(), plan_str.size());
        EXPECT_NE(plan, nullptr);

        auto filter_node =
            plan->plan_node_->plannodes_->sources()[0]->sources()[0].get();
        return test::gen_filter_res(
            filter_node, seg_.get(), N_, MAX_TIMESTAMP, &offsets);
    };

    auto equal_overflow =
        evaluate("match_any(struct_array, $[sub_int] == 2147483648)");
    ASSERT_EQ(equal_overflow->size(), offsets.size());
    TargetBitmapView equal_view(equal_overflow->GetRawData(),
                                equal_overflow->size());
    for (size_t i = 0; i < offsets.size(); ++i) {
        EXPECT_FALSE(equal_view[i]);
        EXPECT_TRUE(equal_overflow->ValidAt(i));
    }

    auto not_equal_overflow =
        evaluate("match_all(struct_array, $[sub_int] != 2147483648)");
    ASSERT_EQ(not_equal_overflow->size(), offsets.size());
    TargetBitmapView not_equal_view(not_equal_overflow->GetRawData(),
                                    not_equal_overflow->size());
    for (size_t i = 0; i < offsets.size(); ++i) {
        EXPECT_TRUE(not_equal_view[i]);
        EXPECT_TRUE(not_equal_overflow->ValidAt(i));
    }

    auto range_overflow = evaluate(
        "match_any(struct_array, 2147483648 < $[sub_int] < 2147483649)");
    ASSERT_EQ(range_overflow->size(), offsets.size());
    TargetBitmapView range_view(range_overflow->GetRawData(),
                                range_overflow->size());
    for (size_t i = 0; i < offsets.size(); ++i) {
        EXPECT_FALSE(range_view[i]);
        EXPECT_TRUE(range_overflow->ValidAt(i));
    }
}

TEST_F(SealedMatchExprTestNoIndex,
       OverflowShortcutWithoutIndexFollowsMovedCursor) {
    // Exercise the same skipped-batch transition through the raw-data cursor.
    EXEC_EVAL_EXPR_BATCH_SIZE.store(128);

    for (const auto& predicate : {
             "$[sub_int] == 2147483648",
             "2147483648 < $[sub_int] < 2147483649",
         }) {
        auto result = ExecuteRetrieve("id >= 896 && match_any(struct_array, " +
                                      std::string(predicate) + ")");
        ASSERT_NE(result, nullptr);
        EXPECT_EQ(result->offset_size(), 0);
    }
}

// Test combining match expression with other expressions (id % 2 == 0 && match_any)
TEST_F(SealedMatchExprTestNoIndex, MatchWithOtherExpr) {
    std::string target_str = "aaa";
    int32_t target_int = 100;

    // Expression: (id % 2 == 0) && match_any(struct_array, $[sub_str] == "aaa" && $[sub_int] > 100)
    std::string predicate = "$[sub_str] == \"" + target_str +
                            "\" && $[sub_int] > " + std::to_string(target_int);
    std::string filter_expr =
        "id % 2 == 0 && match_any(struct_array, " + predicate + ")";

    auto result = ExecuteRetrieve(filter_expr);

    // Verify: all results should have id % 2 == 0 AND match_count > 0
    std::cout << "=== MatchWithOtherExpr (id %% 2 == 0 && MatchAny) ==="
              << std::endl;
    std::cout << "Retrieved " << result->offset_size() << " rows" << std::endl;

    int verified_count = 0;
    for (int i = 0; i < result->offset_size(); ++i) {
        int64_t id = result->offset(i);
        int match_count = CountMatchingElements(id, target_str, target_int);
        bool id_even = (id % 2 == 0);
        bool has_match = (match_count > 0);

        // Both conditions must be true
        EXPECT_TRUE(id_even) << "Row " << id << " should have id %% 2 == 0";
        EXPECT_TRUE(has_match)
            << "Row " << id << " should have match_count > 0";

        if (id_even && has_match) {
            ++verified_count;
        }
    }

    std::cout << "Verified " << verified_count << " rows meet both conditions"
              << std::endl;
    EXPECT_GT(result->offset_size(), 0)
        << "Should have at least some matching rows";
    std::cout << "==============================" << std::endl;
}

TEST_F(SealedMatchExprTestNoIndex, ConjunctSkipMovesMatchChildCursor) {
    std::string target_str = "aaa";
    int32_t target_int = 100;

    // Batch size is 100 in this fixture. The id predicate rejects the first two
    // batches completely, so ConjunctExpr short-circuits and skips MatchExpr.
    std::string predicate = "$[sub_str] == \"" + target_str +
                            "\" && $[sub_int] > " + std::to_string(target_int);
    std::string filter_expr =
        "id > 199 && match_any(struct_array, " + predicate + ")";

    auto result = ExecuteRetrieve(filter_expr);

    std::set<int64_t> expected_rows;
    for (size_t i = 0; i < N_; ++i) {
        if (i > 199 && CountMatchingElements(i, target_str, target_int) > 0) {
            expected_rows.insert(static_cast<int64_t>(i));
        }
    }

    std::set<int64_t> actual_rows;
    for (const auto offset : result->offset()) {
        actual_rows.insert(offset);
    }

    EXPECT_EQ(expected_rows, actual_rows);
}

// ==================== Parameterized Test for Different Int Types ====================
// This tests that int8_t/int16_t/int32_t are correctly handled in ProcessDataChunksForElementLevel

struct IntTypeTestParam {
    DataType int_type;
    std::string type_name;
};

class SealedMatchExprIntTypeTest
    : public ::testing::TestWithParam<IntTypeTestParam> {
 protected:
    void
    SetUp() override {
        saved_batch_size_ = EXEC_EVAL_EXPR_BATCH_SIZE.load();
        EXEC_EVAL_EXPR_BATCH_SIZE.store(100);

        auto param = GetParam();
        int_type_ = param.int_type;

        schema_ = std::make_shared<Schema>();
        vec_fid_ = schema_->AddDebugField(
            "vec", DataType::VECTOR_FLOAT, 4, knowhere::metric::L2);
        int64_fid_ = schema_->AddDebugField("id", DataType::INT64);
        schema_->set_primary_field_id(int64_fid_);

        // Add struct array sub-fields with the parameterized int type
        sub_str_fid_ = schema_->AddDebugArrayField(
            "struct_array[sub_str]", DataType::VARCHAR, false);
        sub_int_fid_ = schema_->AddDebugArrayField(
            "struct_array[sub_int]", int_type_, false);

        GenerateTestData();
        seg_ = CreateSealedWithFieldDataLoaded(schema_, generated_data_);
        // No index loaded - test brute force path (ProcessDataChunksForElementLevel)
    }

    void
    TearDown() override {
        EXEC_EVAL_EXPR_BATCH_SIZE.store(saved_batch_size_);
    }

    void
    GenerateTestData() {
        std::default_random_engine rng(42);
        std::vector<std::string> str_choices = {"aaa", "bbb", "ccc"};
        std::uniform_int_distribution<> str_dist(0, 2);
        // Use small range for int8 compatibility: [-50, 50]
        std::uniform_int_distribution<> int_dist(-50, 50);

        auto insert_data = std::make_unique<InsertRecordProto>();

        // Generate vector field
        std::vector<float> vec_data(N_ * 4);
        std::normal_distribution<float> vec_dist(0, 1);
        for (auto& v : vec_data) {
            v = vec_dist(rng);
        }
        auto vec_array = CreateDataArrayFrom(
            vec_data.data(), nullptr, N_, schema_->operator[](vec_fid_));
        insert_data->mutable_fields_data()->AddAllocated(vec_array.release());

        // Generate id field
        std::vector<int64_t> id_data(N_);
        for (size_t i = 0; i < N_; ++i) {
            id_data[i] = i;
        }
        auto id_array = CreateDataArrayFrom(
            id_data.data(), nullptr, N_, schema_->operator[](int64_fid_));
        insert_data->mutable_fields_data()->AddAllocated(id_array.release());

        // Generate struct_array[sub_str]
        std::vector<milvus::proto::schema::ScalarField> sub_str_data(N_);
        sub_str_arrays_.resize(N_);
        for (size_t i = 0; i < N_; ++i) {
            boost::container::vector<std::string> arr;
            for (int j = 0; j < array_len_; ++j) {
                std::string val = str_choices[str_dist(rng)];
                sub_str_data[i].mutable_string_data()->add_data(val);
                arr.push_back(val);
            }
            sub_str_arrays_[i] = std::move(arr);
        }
        auto sub_str_array =
            CreateDataArrayFrom(sub_str_data.data(),
                                nullptr,
                                N_,
                                schema_->operator[](sub_str_fid_));
        insert_data->mutable_fields_data()->AddAllocated(
            sub_str_array.release());

        // Generate struct_array[sub_int] - store as int32 in proto (will be cast)
        std::vector<milvus::proto::schema::ScalarField> sub_int_data(N_);
        sub_int_arrays_.resize(N_);
        for (size_t i = 0; i < N_; ++i) {
            boost::container::vector<int32_t> arr;
            for (int j = 0; j < array_len_; ++j) {
                int32_t val = int_dist(rng);
                sub_int_data[i].mutable_int_data()->add_data(val);
                arr.push_back(val);
            }
            sub_int_arrays_[i] = std::move(arr);
        }
        auto sub_int_array =
            CreateDataArrayFrom(sub_int_data.data(),
                                nullptr,
                                N_,
                                schema_->operator[](sub_int_fid_));
        insert_data->mutable_fields_data()->AddAllocated(
            sub_int_array.release());

        insert_data->set_num_rows(N_);

        generated_data_.schema_ = schema_;
        generated_data_.raw_ = insert_data.release();
        for (size_t i = 0; i < N_; ++i) {
            generated_data_.row_ids_.push_back(i);
            generated_data_.timestamps_.push_back(i);
        }
    }

    int
    CountMatchingElements(int64_t row_idx,
                          const std::string& target_str,
                          int32_t target_int) const {
        int count = 0;
        size_t len = std::min(sub_str_arrays_[row_idx].size(),
                              sub_int_arrays_[row_idx].size());
        for (size_t j = 0; j < len; ++j) {
            bool str_match = (sub_str_arrays_[row_idx][j] == target_str);
            bool int_match = (sub_int_arrays_[row_idx][j] > target_int);
            if (str_match && int_match) {
                ++count;
            }
        }
        return count;
    }

    // Create retrieve filter expression with specified match type, count, and target values
    std::string
    CreateRetrieveFilterExpr(const std::string& match_type,
                             int64_t count,
                             const std::string& target_str,
                             int32_t target_int) {
        std::string predicate = "$[sub_str] == \"" + target_str +
                                "\" && $[sub_int] > " +
                                std::to_string(target_int);

        if (match_type == "MatchAny") {
            return "match_any(struct_array, " + predicate + ")";
        } else if (match_type == "MatchAll") {
            return "match_all(struct_array, " + predicate + ")";
        } else if (match_type == "MatchLeast") {
            return "match_least(struct_array, " + predicate +
                   ", threshold=" + std::to_string(count) + ")";
        } else if (match_type == "MatchMost") {
            return "match_most(struct_array, " + predicate +
                   ", threshold=" + std::to_string(count) + ")";
        } else if (match_type == "MatchExact") {
            return "match_exact(struct_array, " + predicate +
                   ", threshold=" + std::to_string(count) + ")";
        }
        return "";
    }

    std::string
    OverflowLiteral() const {
        switch (int_type_) {
            case DataType::INT8:
                return "128";
            case DataType::INT16:
                return "32768";
            case DataType::INT32:
                return "2147483648";
            default:
                return "0";
        }
    }

    std::unique_ptr<proto::segcore::RetrieveResults>
    ExecuteRetrieve(const std::string& filter_expr) {
        ScopedSchemaHandle schema_handle(*schema_);
        auto plan_str = schema_handle.Parse(filter_expr);
        auto plan =
            CreateRetrievePlanByExpr(schema_, plan_str.data(), plan_str.size());
        EXPECT_NE(plan, nullptr);

        return seg_->Retrieve(
            nullptr, plan.get(), 1L << 63, DEFAULT_MAX_OUTPUT_SIZE, false);
    }

    std::set<int64_t>
    ComputeExpectedRows(const std::string& target_str,
                        int32_t target_int,
                        int64_t threshold,
                        std::function<bool(int, int, int64_t)> verify_func) {
        std::set<int64_t> expected;
        for (size_t i = 0; i < N_; ++i) {
            int match_count = CountMatchingElements(i, target_str, target_int);
            if (verify_func(match_count, array_len_, threshold)) {
                expected.insert(static_cast<int64_t>(i));
            }
        }
        return expected;
    }

    DataType int_type_;
    std::shared_ptr<Schema> schema_;
    FieldId vec_fid_;
    FieldId int64_fid_;
    FieldId sub_str_fid_;
    FieldId sub_int_fid_;

    std::vector<boost::container::vector<std::string>> sub_str_arrays_;
    std::vector<boost::container::vector<int32_t>> sub_int_arrays_;

    GeneratedData generated_data_;
    SegmentSealedUPtr seg_;

    static constexpr size_t N_ = 1000;
    static constexpr int array_len_ = 5;
    int64_t saved_batch_size_{0};
};

TEST_P(SealedMatchExprIntTypeTest, MatchAnyBruteForce) {
    auto param = GetParam();
    std::string target_str = "aaa";
    int32_t target_int = 0;  // Use 0 as threshold for more matches

    auto filter_expr =
        CreateRetrieveFilterExpr("MatchAny", 0, target_str, target_int);
    auto result = ExecuteRetrieve(filter_expr);

    auto expected_rows = ComputeExpectedRows(
        target_str,
        target_int,
        0,
        [](int match_count, int /*element_count*/, int64_t /*threshold*/) {
            return match_count > 0;
        });

    std::set<int64_t> actual_rows;
    for (const auto& offset : result->offset()) {
        actual_rows.insert(offset);
    }

    std::cout << "=== MatchAny BruteForce (" << param.type_name
              << ") ===" << std::endl;
    std::cout << "Expected rows: " << expected_rows.size() << std::endl;
    std::cout << "Actual rows: " << actual_rows.size() << std::endl;

    // Check for mismatches
    std::vector<int64_t> missing_rows;
    for (auto row : expected_rows) {
        if (actual_rows.find(row) == actual_rows.end()) {
            missing_rows.push_back(row);
        }
    }

    std::vector<int64_t> extra_rows;
    for (auto row : actual_rows) {
        if (expected_rows.find(row) == expected_rows.end()) {
            extra_rows.push_back(row);
        }
    }

    if (!missing_rows.empty()) {
        std::cout << "Missing rows (first 10): ";
        for (size_t i = 0; i < std::min(missing_rows.size(), size_t(10)); ++i) {
            std::cout << missing_rows[i] << " ";
        }
        std::cout << std::endl;
    }

    if (!extra_rows.empty()) {
        std::cout << "Extra rows (first 10): ";
        for (size_t i = 0; i < std::min(extra_rows.size(), size_t(10)); ++i) {
            std::cout << extra_rows[i] << " ";
        }
        std::cout << std::endl;
    }

    EXPECT_TRUE(missing_rows.empty())
        << param.type_name << " has " << missing_rows.size()
        << " false negatives";
    EXPECT_TRUE(extra_rows.empty()) << param.type_name << " has "
                                    << extra_rows.size() << " false positives";
    EXPECT_EQ(expected_rows.size(), actual_rows.size())
        << param.type_name << " row count mismatch";

    std::cout << "==============================" << std::endl;
}

TEST_P(SealedMatchExprIntTypeTest, MatchAnyOverflowShortcutReturnsNoRows) {
    auto param = GetParam();
    auto filter_expr =
        "match_any(struct_array, $[sub_int] == " + OverflowLiteral() + ")";
    auto result = ExecuteRetrieve(filter_expr);

    ASSERT_NE(result, nullptr);
    EXPECT_EQ(result->offset_size(), 0)
        << param.type_name << " overflow equality should match no rows";
}

TEST_P(SealedMatchExprIntTypeTest, MatchLeastBruteForce) {
    auto param = GetParam();
    std::string target_str = "aaa";
    int32_t target_int = 0;
    int64_t threshold = 2;

    auto filter_expr = CreateRetrieveFilterExpr(
        "MatchLeast", threshold, target_str, target_int);
    auto result = ExecuteRetrieve(filter_expr);

    auto expected_rows = ComputeExpectedRows(
        target_str,
        target_int,
        threshold,
        [](int match_count, int /*element_count*/, int64_t threshold) {
            return match_count >= threshold;
        });

    std::set<int64_t> actual_rows;
    for (const auto& offset : result->offset()) {
        actual_rows.insert(offset);
    }

    std::cout << "=== MatchLeast(2) BruteForce (" << param.type_name
              << ") ===" << std::endl;
    std::cout << "Expected rows: " << expected_rows.size() << std::endl;
    std::cout << "Actual rows: " << actual_rows.size() << std::endl;

    EXPECT_EQ(expected_rows.size(), actual_rows.size())
        << param.type_name << " row count mismatch";

    std::cout << "==============================" << std::endl;
}

TEST_F(SealedMatchExprTest, SkippedAndRowDomainLegacyIndexFallsBackToRawData) {
    const std::string target_str = "aaa";
    std::set<int64_t> expected_rows;
    for (size_t i = 0; i < N_; ++i) {
        if (std::find(sub_str_arrays_[i].begin(),
                      sub_str_arrays_[i].end(),
                      target_str) != sub_str_arrays_[i].end()) {
            expected_rows.insert(static_cast<int64_t>(i));
        }
    }

    const std::string filter_expr =
        "match_any(struct_array, $[sub_str] == \"aaa\")";

    auto* sealed = dynamic_cast<ChunkedSegmentSealedImpl*>(seg_.get());
    ASSERT_NE(sealed, nullptr);

    // 1. Replace with a skipped LoadIndexInfo drops the old index and executes
    // accurately via RawData.
    {
        LoadIndexInfo skipped_info{};
        skipped_info.field_id = sub_str_fid_.get();
        skipped_info.skipped = true;
        sealed->TestLoadIndex(skipped_info, true, nullptr);
        EXPECT_FALSE(seg_->HasIndex(sub_str_fid_));

        auto result = ExecuteRetrieve(filter_expr);
        ASSERT_NE(result, nullptr);
        std::set<int64_t> actual_rows;
        for (const auto& offset : result->offset()) {
            actual_rows.insert(offset);
        }
        EXPECT_EQ(actual_rows, expected_rows);
    }

    // 2. Direct load of a non-nested (row-domain) index declines ScalarIndex
    // execution for element-level expressions and falls back to RawData.
    {
        auto row_domain_index =
            std::make_unique<index::InvertedIndexTantivy<std::string>>();
        Config cfg;
        cfg["is_array"] = true;
        row_domain_index->BuildWithRawDataForUT(
            N_, sub_str_arrays_.data(), cfg);
        ASSERT_FALSE(row_domain_index->IsNestedIndex());

        LoadIndexInfo row_info{};
        row_info.field_id = sub_str_fid_.get();
        row_info.index_params = GenIndexParams(row_domain_index.get());
        row_info.cache_index = CreateTestCacheIndex(
            "sub_str_row_domain", std::move(row_domain_index));
        sealed->TestLoadIndex(row_info, true, nullptr);

        auto result = ExecuteRetrieve(filter_expr);
        ASSERT_NE(result, nullptr);
        std::set<int64_t> actual_rows;
        for (const auto& offset : result->offset()) {
            actual_rows.insert(offset);
        }
        EXPECT_EQ(actual_rows, expected_rows);
    }
}

INSTANTIATE_TEST_SUITE_P(
    IntTypes,
    SealedMatchExprIntTypeTest,
    ::testing::Values(IntTypeTestParam{DataType::INT8, "INT8"},
                      IntTypeTestParam{DataType::INT16, "INT16"},
                      IntTypeTestParam{DataType::INT32, "INT32"}),
    [](const ::testing::TestParamInfo<IntTypeTestParam>& info) {
        return info.param.type_name;
    });

TEST_F(MatchExprTest, WholeFilterCacheDistinguishesInnerPredicates) {
    using exec::ExprResCacheManager;
    auto& cache = ExprResCacheManager::Instance();
    auto reset = folly::makeGuard([&] {
        cache.Clear();
        ExprResCacheManager::SetEnabled(false);
        EXPECT_TRUE(cache.SetConfig(exec::CacheConfig{}));
    });
    auto data = DataGen(schema_, N_);
    *data.raw_ = *insert_data_;
    auto sealed = CreateSealedWithFieldDataLoaded(schema_, data);
    const auto path =
        (std::filesystem::temp_directory_path() /
         ("match-generation-" +
          std::to_string(
              std::chrono::steady_clock::now().time_since_epoch().count())))
            .string();
    auto cleanup = folly::makeGuard([&] {
        cache.Clear();
        std::filesystem::remove_all(path);
    });
    for (auto mode : {exec::CacheMode::Memory, exec::CacheMode::Disk}) {
        exec::CacheConfig config;
        config.mode = mode;
        config.disk_base_path = path;
        config.disk_max_file_size = 1 << 20;
        config.admission_threshold = 1;
        config.mem_min_eval_duration_us = config.disk_min_eval_duration_us = 0;
        ASSERT_TRUE(cache.SetConfig(config));
        ExprResCacheManager::SetEnabled(true);
        for (auto type : {expr::MatchType::MatchAny,
                          expr::MatchType::MatchAll,
                          expr::MatchType::MatchLeast,
                          expr::MatchType::MatchMost,
                          expr::MatchType::MatchExact}) {
            cache.Clear();
            const int64_t count = type == expr::MatchType::MatchExact
                                      ? array_len_
                                  : type == expr::MatchType::MatchLeast ? 1
                                                                        : 0;
            std::vector<std::shared_ptr<plan::FilterBitsNode>> plans;
            for (int threshold : {0, 1000}) {
                auto column = expr::ColumnInfo(sub_int_fid_, DataType::ARRAY);
                column.element_type_ = DataType::INT32;
                column.element_level_ = true;
                proto::plan::GenericValue value;
                value.set_int64_val(threshold);
                auto predicate = std::make_shared<expr::UnaryRangeFilterExpr>(
                    column, proto::plan::OpType::GreaterThan, value);
                auto match = std::make_shared<expr::MatchExpr>(
                    "struct_array", type, count, predicate);
                plans.push_back(std::make_shared<plan::FilterBitsNode>(
                    DEFAULT_PLANNODE_ID, match));
            }
            ASSERT_NE(plans[0]->ToString(), plans[1]->ToString());
            for (int pass = 0; pass < 3; ++pass) {
                for (size_t i = 0; i < plans.size(); ++i) {
                    auto context = std::make_shared<exec::QueryContext>(
                        DEAFULT_QUERY_ID, sealed.get(), N_, MAX_TIMESTAMP);
                    context->set_read_snapshot(sealed->CaptureReadSnapshot());
                    context->set_enable_expr_cache(true);
                    context->set_enable_sub_expr_cache_write(false);
                    auto fragment = plan::PlanFragment(plans[i]);
                    auto result = query::ExecPlanNodeVisitor::ExecuteTask(
                        fragment, context);
                    auto column = std::dynamic_pointer_cast<ColumnVector>(
                        result->childrens()[0]);
                    ASSERT_NE(column, nullptr);
                    BitsetTypeView excluded(column->GetRawData(),
                                            column->size());
                    const bool matches =
                        type == expr::MatchType::MatchMost ? i == 1 : i == 0;
                    EXPECT_EQ(excluded.count(), matches ? 0 : N_);
                }
            }
            EXPECT_EQ(cache.GetEntryCount(), 2);
        }
    }
}

// Exercise the upstream element-text semantics with the new cache/flight
// layer both disabled and enabled. Element-domain results must stay private.
class MatchExprStructText
    : public ::testing::TestWithParam<std::tuple<bool, bool>> {
 protected:
    void
    SetUp() override {
        auto& cache = exec::ExprResCacheManager::Instance();
        exec::ExprResCacheManager::SetEnabled(false);
        cache.Clear();
        exec::CacheConfig config;
        config.admission_threshold = 1;
        config.mem_min_eval_duration_us = 0;
        ASSERT_TRUE(cache.SetConfig(config));
        exec::ExprCacheFlightConfig flights;
        flights.enabled = std::get<1>(GetParam());
        ASSERT_TRUE(cache.Flights().Configure(flights));
        exec::ExprResCacheManager::SetEnabled(std::get<1>(GetParam()));
    }

    void
    TearDown() override {
        auto& cache = exec::ExprResCacheManager::Instance();
        EXPECT_EQ(cache.GetEntryCount(), 0);
        EXPECT_EQ(cache.Flights().GetStats().waiters, 0);
        EXPECT_EQ(cache.Flights().GetStats().flights, 0);
        exec::ExprResCacheManager::SetEnabled(false);
        cache.Clear();
        EXPECT_TRUE(cache.Flights().Configure({}));
        EXPECT_TRUE(cache.SetConfig(exec::CacheConfig{}));
    }
};

TEST_P(MatchExprStructText, QuantifiesTextDocumentsOnGrowingAndSealed) {
    const auto previous = EXEC_EVAL_EXPR_BATCH_SIZE.exchange(2);
    auto restore =
        folly::makeGuard([&] { EXEC_EVAL_EXPR_BATCH_SIZE.store(previous); });
    auto schema = std::make_shared<Schema>();
    const auto pk = schema->AddDebugField("id", DataType::INT64);
    schema->set_primary_field_id(pk);
    const auto score =
        schema->AddDebugArrayField("reviews[score]", DataType::INT32, false);
    const FieldId body(220);
    proto::schema::FieldSchema field;
    field.set_fieldid(body.get());
    field.set_name("reviews[body]");
    field.set_data_type(proto::schema::DataType::Array);
    field.set_element_type(proto::schema::DataType::VarChar);
    field.set_element_nullable(std::get<0>(GetParam()));
    for (const char* key :
         {"enable_match", "enable_analyzer", "__array_text_match__"}) {
        auto* param = field.add_type_params();
        param->set_key(key);
        param->set_value("true");
    }
    schema->AddField(FieldMeta::ParseFrom(field));
    const std::vector<std::vector<std::string>> texts = {
        {"new", "york"}, {"new york", "new york"}, {}, {"new york", "x"}, {}};
    const int64_t n = texts.size();
    std::vector<int64_t> ids(n);
    std::iota(ids.begin(), ids.end(), 0);
    std::vector<proto::schema::ScalarField> bodies(n), scores(n);
    for (int64_t i = 0; i < n; ++i) {
        auto* strings = bodies[i].mutable_string_data();
        auto* integers = scores[i].mutable_int_data();
        for (size_t j = 0; j < texts[i].size(); ++j) {
            if (std::get<0>(GetParam())) {
                bodies[i].add_valid_data(!(i == 3 && j == 1));
            }
            strings->add_data(texts[i][j]);
            integers->add_data(i == 3 && j == 0 ? 0 : 1);
        }
    }
    auto insert = std::make_unique<InsertRecordProto>();
    insert->set_num_rows(n);
    auto* fields = insert->mutable_fields_data();
    fields->AddAllocated(
        CreateDataArrayFrom(ids.data(), nullptr, n, (*schema)[pk]).release());
    fields->AddAllocated(
        CreateDataArrayFrom(bodies.data(), nullptr, n, (*schema)[body])
            .release());
    fields->AddAllocated(
        CreateDataArrayFrom(scores.data(), nullptr, n, (*schema)[score])
            .release());
    GeneratedData generated;
    generated.raw_ = insert.release();
    generated.schema_ = schema;
    generated.row_ids_ = ids;
    generated.timestamps_.assign(ids.begin(), ids.end());
    ScopedSchemaHandle handle(*schema);
    // Each parameter combination needs a fresh manifest: the writer appends
    // files when the base path already contains a committed version.
    const auto path =
        (std::filesystem::temp_directory_path() /
         ("milvus_match_struct_text_" +
          std::to_string(
              std::chrono::steady_clock::now().time_since_epoch().count())))
            .string();
    auto directory_guard =
        folly::makeGuard([&] { std::filesystem::remove_all(path); });
    for (bool sealed : {false, true}) {
        SCOPED_TRACE(sealed);
        std::unique_ptr<SegmentInternalInterface> segment;
        if (sealed) {
            if (std::get<0>(GetParam())) {
                // Element-nullable arrays are written as native lists in Storage V3.
                auto storage_proto = schema->ToProto();
                for (auto [id, name] :
                     {std::pair{RowFieldID, "RowID"},
                      std::pair{TimestampFieldID, "Timestamp"}}) {
                    auto* system = storage_proto.add_fields();
                    system->set_fieldid(id.get());
                    system->set_name(name);
                    system->set_data_type(proto::schema::DataType::Int64);
                }
                auto storage_schema = Schema::ParseFrom(storage_proto);
                arrow::Int64Builder id_builder;
                ASSERT_TRUE(id_builder.AppendValues(ids).ok());
                auto ids_column = id_builder.Finish().ValueOrDie();
                auto strings = std::make_shared<arrow::StringBuilder>();
                arrow::ListBuilder list(arrow::default_memory_pool(),
                                        strings,
                                        GetArrowDataType((*schema)[body]));
                arrow::BinaryBuilder score_builder;
                for (int64_t i = 0; i < n; ++i) {
                    ASSERT_TRUE(list.Append().ok());
                    for (size_t j = 0; j < texts[i].size(); ++j) {
                        ASSERT_TRUE((bodies[i].valid_data(j)
                                         ? strings->Append(texts[i][j])
                                         : strings->AppendNull())
                                        .ok());
                    }
                    ASSERT_TRUE(
                        score_builder.Append(scores[i].SerializeAsString())
                            .ok());
                }
                auto body_column = list.Finish().ValueOrDie();
                auto score_column = score_builder.Finish().ValueOrDie();
                arrow::ArrayVector columns;
                for (const auto id : storage_schema->get_field_ids()) {
                    columns.push_back(
                        id == body ? body_column
                                   : (id == score ? score_column : ids_column));
                }
                auto batch = arrow::RecordBatch::Make(
                    storage_schema->ConvertToLoonArrowSchema(),
                    n,
                    std::move(columns));
                auto version = test::WriteRecordBatchesToV3(
                    storage_schema,
                    path,
                    {batch},
                    test::GenerateColumnGroupPattern(storage_schema));
                proto::segcore::SegmentLoadInfo info;
                info.set_collectionid(1);
                info.set_partitionid(2);
                info.set_segmentid(3);
                info.set_storageversion(STORAGE_V3);
                info.set_num_of_rows(n);
                info.set_manifest_path(nlohmann::json{
                    {"base_path", path},
                    {"ver", version}}.dump());
                auto loaded =
                    CreateSealedSegment(storage_schema, empty_index_meta, 3);
                loaded->SetLoadInfo(info);
                tracer::TraceContext trace;
                loaded->Load(trace, nullptr);
                segment = std::move(loaded);
            } else {
                auto loaded =
                    CreateSealedWithFieldDataLoaded(schema, generated);
                loaded->CreateTextIndex(body);
                segment = std::move(loaded);
            }
        } else {
            auto growing = CreateGrowingSegment(schema, empty_index_meta);
            growing->PreInsert(n);
            growing->Insert(
                0, n, ids.data(), generated.timestamps_.data(), generated.raw_);
            auto idx = growing->GetTextIndex(nullptr, body);
            idx.get()->Commit();
            idx.get()->Reload();
            segment = std::move(growing);
        }
        const std::vector<std::pair<std::string, std::vector<bool>>> cases{
            {R"(match_any(reviews, $[body] == "new" && $[body] == "york"))",
             {false, false, false, false, false}},
            {R"(match_any(reviews, $[body] == "new" || $[body] == "york"))",
             {true, false, false, false, false}},
            {R"(match_all(reviews, $[body] >= "new" && $[body] < "z"))",
             {true, true, true, !std::get<0>(GetParam()), true}},
            {R"(match_all(reviews, not ($[body] == "new" && $[body] == "york")))",
             {true, true, true, !std::get<0>(GetParam()), true}},
            {R"(match_any(reviews, phrase_match($[body], "new york", 99)))",
             {false, true, false, true, false}},
            {R"(match_all(reviews, text_match($[body], "new")))",
             {false, true, true, false, true}},
            {R"(match_exact(reviews, phrase_match($[body], "new york"), threshold=2))",
             {false, true, false, false, false}},
            {R"(match_least(reviews, text_match($[body], "new york", minimum_should_match=2), threshold=1))",
             {false, true, false, true, false}},
            {R"(match_most(reviews, text_match($[body], "york"), threshold=0))",
             {false, false, true, false, true}},
            {R"(match_any(reviews, not text_match($[body], "new")))",
             {true, false, false, !std::get<0>(GetParam()), false}},
            {R"(match_any(reviews, $[score] == 1 && phrase_match($[body], "new york")))",
             {false, true, false, false, false}},
            {R"(match_any(reviews, text_match_fuzzy($[body], "yorl", max_edit_distance=1)))",
             {true, true, false, true, false}},
            {R"(match_any(reviews, text_match_fuzzy($[body], "yorl", max_edit_distance=0)))",
             {false, false, false, false, false}},
        };
        for (const auto& [query, expected] : cases) {
            SCOPED_TRACE(query);
            auto bytes = handle.Parse(query);
            auto plan =
                CreateRetrievePlanByExpr(schema, bytes.data(), bytes.size());
            auto node = plan->plan_node_->plannodes_->sources().front();
            auto hits = ExecuteQueryExpr(node, segment.get(), n, MAX_TIMESTAMP);
            ASSERT_EQ(hits.size(), n);
            for (int64_t i = 0; i < n; ++i)
                EXPECT_EQ(bool(hits[i]), expected[i]);

            exec::OffsetVector offsets{3, 1, 3, 2, 0};
            auto batch = test::gen_filter_res(
                node.get(), segment.get(), n, MAX_TIMESTAMP, &offsets);
            ASSERT_EQ(batch->size(), offsets.size());
            TargetBitmapView selected(batch->GetRawData(), batch->size());
            for (size_t i = 0; i < offsets.size(); ++i)
                EXPECT_EQ(bool(selected[i]), expected[offsets[i]]);
        }
    }
}

namespace {

// Growing text indexes commit inserted rows on a wall-clock interval, which a
// slow build can exceed at any point. Tests of uncommitted rows use an interval
// longer than any test run. The tail stays uncommitted until a read requires it.
constexpr int64_t kTextCommitAfterTestMs = 60 * 60 * 1000;
using proto::common::ConsistencyLevel;

SegmentGrowingPtr
CreateGrowingSegmentWithTextCommitInterval(const SchemaPtr& schema,
                                           int64_t interval_ms) {
    ScopedSegcoreConfigRestore restore;
    SegcoreConfig::default_config().set_growing_text_commit_interval_ms(
        interval_ms);
    return CreateGrowingSegment(schema, empty_index_meta);
}

}  // namespace

TEST_P(MatchExprStructText, UncommittedGrowingTextRowsStayUnknownUnderMatch) {
    const auto previous = EXEC_EVAL_EXPR_BATCH_SIZE.exchange(2);
    auto restore =
        folly::makeGuard([&] { EXEC_EVAL_EXPR_BATCH_SIZE.store(previous); });
    auto schema = std::make_shared<Schema>();
    const auto pk = schema->AddDebugField("id", DataType::INT64);
    schema->set_primary_field_id(pk);
    const auto score =
        schema->AddDebugArrayField("reviews[score]", DataType::INT32, false);
    const FieldId body(220);
    proto::schema::FieldSchema field;
    field.set_fieldid(body.get());
    field.set_name("reviews[body]");
    field.set_data_type(proto::schema::DataType::Array);
    field.set_element_type(proto::schema::DataType::VarChar);
    field.set_element_nullable(std::get<0>(GetParam()));
    for (const char* key :
         {"enable_match", "enable_analyzer", "__array_text_match__"}) {
        auto* param = field.add_type_params();
        param->set_key(key);
        param->set_value("true");
    }
    schema->AddField(FieldMeta::ParseFrom(field));

    auto make_insert = [&](const std::vector<int64_t>& ids,
                           const std::vector<std::vector<std::string>>& texts,
                           const std::vector<std::vector<int32_t>>& scores_in) {
        const auto count = static_cast<int64_t>(ids.size());
        std::vector<proto::schema::ScalarField> bodies(count), scores(count);
        for (int64_t i = 0; i < count; ++i) {
            auto* strings = bodies[i].mutable_string_data();
            auto* integers = scores[i].mutable_int_data();
            for (size_t j = 0; j < texts[i].size(); ++j) {
                if (std::get<0>(GetParam())) {
                    bodies[i].add_valid_data(true);
                }
                strings->add_data(texts[i][j]);
                integers->add_data(scores_in[i][j]);
            }
        }
        auto insert = std::make_unique<InsertRecordProto>();
        insert->set_num_rows(count);
        auto* fields = insert->mutable_fields_data();
        fields->AddAllocated(
            CreateDataArrayFrom(ids.data(), nullptr, count, (*schema)[pk])
                .release());
        fields->AddAllocated(
            CreateDataArrayFrom(bodies.data(), nullptr, count, (*schema)[body])
                .release());
        fields->AddAllocated(
            CreateDataArrayFrom(scores.data(), nullptr, count, (*schema)[score])
                .release());
        return insert;
    };

    auto growing = CreateGrowingSegmentWithTextCommitInterval(
        schema, kTextCommitAfterTestMs);

    // Batch 1 (2 rows, 2 elements): committed explicitly. The commit interval
    // keeps the next batch uncommitted until Phase B commits it.
    std::vector<int64_t> ids1{0, 1};
    std::vector<Timestamp> ts1{0, 1};
    auto insert1 = make_insert(ids1, {{"alpha"}, {"new york"}}, {{1}, {1}});
    growing->PreInsert(2);
    growing->Insert(0, 2, ids1.data(), ts1.data(), insert1.get());
    {
        auto idx = growing->GetTextIndex(nullptr, body);
        idx.get()->Commit();
        idx.get()->Reload();
        ASSERT_EQ(idx.get()->Count(), 2);
    }

    // Batch 2 (2 rows, 3 elements): visible in active_count (4), uncommitted.
    std::vector<int64_t> ids2{2, 3};
    std::vector<Timestamp> ts2{2, 3};
    auto insert2 =
        make_insert(ids2, {{"new york"}, {"new york", "x"}}, {{1}, {1, 1}});
    growing->PreInsert(2);
    growing->Insert(2, 2, ids2.data(), ts2.data(), insert2.get());
    ASSERT_EQ(growing->GetTextIndex(nullptr, body).get()->Count(), 2);

    const std::vector<std::pair<std::string, std::vector<bool>>> cases{
        {R"(not match_any(reviews, text_match($[body], "new")))",
         {true, false, false, false}},
        {R"(match_most(reviews, text_match($[body], "new"), threshold=0))",
         {true, false, false, false}},
        {R"(match_exact(reviews, text_match($[body], "new"), threshold=0))",
         {true, false, false, false}},
        {R"(not match_all(reviews, text_match($[body], "new")))",
         {true, false, false, true}},
        {R"(match_any(reviews, text_match($[body], "new")))",
         {false, true, true, true}},
        {R"(match_any(reviews, $[score] == 1 && text_match($[body], "new")))",
         {false, true, true, true}},
        {R"(match_any(reviews, not text_match($[body], "new")))",
         {true, false, false, true}},
    };

    ScopedSchemaHandle handle(*schema);
    // Phase A: uncommitted rows 2 & 3 must stay UNKNOWN (value=false,
    // valid=false) and never false-positive.
    for (const auto& [query, expected] : cases) {
        SCOPED_TRACE("uncommitted: " + query);
        auto bytes = handle.Parse(query);
        auto plan =
            CreateRetrievePlanByExpr(schema, bytes.data(), bytes.size());
        auto node = plan->plan_node_->plannodes_->sources().front();
        auto hits = ExecuteQueryExpr(
            node, growing.get(), 4, MAX_TIMESTAMP, ConsistencyLevel::Bounded);
        ASSERT_EQ(hits.size(), 4);
        EXPECT_EQ(bool(hits[0]), expected[0]);
        EXPECT_EQ(bool(hits[1]), expected[1]);
        EXPECT_FALSE(bool(hits[2]));
        EXPECT_FALSE(bool(hits[3]));

        exec::OffsetVector offsets{3, 1, 2, 0};
        auto batch = test::gen_filter_res(node.get(),
                                          growing.get(),
                                          4,
                                          MAX_TIMESTAMP,
                                          &offsets,
                                          ConsistencyLevel::Bounded);
        ASSERT_EQ(batch->size(), offsets.size());
        TargetBitmapView data(batch->GetRawData(), batch->size());
        TargetBitmapView valid(batch->GetValidRawData(), batch->size());
        for (size_t i = 0; i < offsets.size(); ++i) {
            if (offsets[i] < 2) {
                EXPECT_TRUE(bool(valid[i]));
                EXPECT_EQ(bool(data[i]), expected[offsets[i]]);
            } else {
                EXPECT_FALSE(bool(valid[i]));
                EXPECT_FALSE(bool(data[i]));
            }
        }
    }
    ASSERT_EQ(growing->GetTextIndex(nullptr, body).get()->Count(), 2);

    // Phase B: the first Strong read makes all five elements visible.
    for (size_t idx_case = 0; idx_case < cases.size(); ++idx_case) {
        const auto& [query, expected] = cases[idx_case];
        SCOPED_TRACE("committed: " + query);
        auto bytes = handle.Parse(query);
        auto plan =
            CreateRetrievePlanByExpr(schema, bytes.data(), bytes.size());
        auto node = plan->plan_node_->plannodes_->sources().front();
        auto hits = ExecuteQueryExpr(node, growing.get(), 4, MAX_TIMESTAMP);
        if (idx_case == 0) {
            ASSERT_EQ(growing->GetTextIndex(nullptr, body).get()->Count(), 5);
        }
        ASSERT_EQ(hits.size(), 4);
        for (int64_t i = 0; i < 4; ++i) {
            EXPECT_EQ(bool(hits[i]), expected[i]);
        }

        exec::OffsetVector offsets{3, 1, 2, 0};
        auto batch = test::gen_filter_res(
            node.get(), growing.get(), 4, MAX_TIMESTAMP, &offsets);
        ASSERT_EQ(batch->size(), offsets.size());
        TargetBitmapView data(batch->GetRawData(), batch->size());
        TargetBitmapView valid(batch->GetValidRawData(), batch->size());
        for (size_t i = 0; i < offsets.size(); ++i) {
            EXPECT_TRUE(bool(valid[i]));
            EXPECT_EQ(bool(data[i]), expected[offsets[i]]);
        }
    }
}

TEST_P(MatchExprStructText,
       UncommittedGrowingEmptyArraysAndCompoundPredicates) {
    const auto previous = EXEC_EVAL_EXPR_BATCH_SIZE.exchange(16);
    auto restore =
        folly::makeGuard([&] { EXEC_EVAL_EXPR_BATCH_SIZE.store(previous); });
    auto schema = std::make_shared<Schema>();
    const auto pk = schema->AddDebugField("id", DataType::INT64);
    schema->set_primary_field_id(pk);
    const auto score =
        schema->AddDebugArrayField("reviews[score]", DataType::INT32, false);
    const FieldId body(220);
    proto::schema::FieldSchema field;
    field.set_fieldid(body.get());
    field.set_name("reviews[body]");
    field.set_data_type(proto::schema::DataType::Array);
    field.set_element_type(proto::schema::DataType::VarChar);
    field.set_element_nullable(std::get<0>(GetParam()));
    for (const char* key :
         {"enable_match", "enable_analyzer", "__array_text_match__"}) {
        auto* param = field.add_type_params();
        param->set_key(key);
        param->set_value("true");
    }
    schema->AddField(FieldMeta::ParseFrom(field));

    auto make_insert = [&](const std::vector<int64_t>& ids,
                           const std::vector<std::vector<std::string>>& texts,
                           const std::vector<std::vector<int32_t>>& scores_in) {
        const auto count = static_cast<int64_t>(ids.size());
        std::vector<proto::schema::ScalarField> bodies(count), scores(count);
        for (int64_t i = 0; i < count; ++i) {
            auto* strings = bodies[i].mutable_string_data();
            auto* integers = scores[i].mutable_int_data();
            for (size_t j = 0; j < texts[i].size(); ++j) {
                if (std::get<0>(GetParam())) {
                    bodies[i].add_valid_data(true);
                }
                strings->add_data(texts[i][j]);
                integers->add_data(scores_in[i][j]);
            }
        }
        auto insert = std::make_unique<InsertRecordProto>();
        insert->set_num_rows(count);
        auto* fields = insert->mutable_fields_data();
        fields->AddAllocated(
            CreateDataArrayFrom(ids.data(), nullptr, count, (*schema)[pk])
                .release());
        fields->AddAllocated(
            CreateDataArrayFrom(bodies.data(), nullptr, count, (*schema)[body])
                .release());
        fields->AddAllocated(
            CreateDataArrayFrom(scores.data(), nullptr, count, (*schema)[score])
                .release());
        return insert;
    };

    // Each sub-phase starts with rows 2-4 uncommitted.
    auto make_uncommitted_growing = [&]() {
        auto seg = CreateGrowingSegmentWithTextCommitInterval(
            schema, kTextCommitAfterTestMs);
        std::vector<int64_t> ids1{0, 1};
        std::vector<Timestamp> ts1{0, 1};
        auto insert1 = make_insert(ids1, {{"alpha"}, {"needle"}}, {{0}, {1}});
        seg->PreInsert(2);
        seg->Insert(0, 2, ids1.data(), ts1.data(), insert1.get());
        {
            auto idx = seg->GetTextIndex(nullptr, body);
            idx.get()->Commit();
            idx.get()->Reload();
            EXPECT_EQ(idx.get()->Count(), 2);
        }

        // Uncommitted tail rows:
        // row 2: reviews=[] (empty non-null array)
        // row 3: reviews=[{body:"needle", score:1}] (1 element, all score=1)
        // row 4: reviews=[{body:"other", score:0}, {body:"needle", score:1}]
        std::vector<int64_t> ids2{2, 3, 4};
        std::vector<Timestamp> ts2{2, 3, 4};
        auto insert2 = make_insert(
            ids2, {{}, {"needle"}, {"other", "needle"}}, {{}, {1}, {0, 1}});
        seg->PreInsert(3);
        seg->Insert(2, 3, ids2.data(), ts2.data(), insert2.get());
        EXPECT_EQ(seg->GetTextIndex(nullptr, body).get()->Count(), 2);
        return seg;
    };

    ScopedSchemaHandle handle(*schema);
    const exec::OffsetVector single_empty{2};
    const exec::OffsetVector tail_offsets{2, 3, 4};

    // 1. Empty array row 2 must evaluate identically whether alone or alongside
    // non-empty uncommitted rows across sequential, candidate-filtered, and
    // offset-input paths.
    struct EmptyPeerCase {
        std::string solo_query;
        std::string pair_query;
        std::string raw_query;
        bool expected;
    };
    const std::vector<EmptyPeerCase> empty_cases{
        {R"(id == 2 && match_exact(reviews, text_match($[body], "needle"), threshold=0))",
         R"(id in [2, 3] && match_exact(reviews, text_match($[body], "needle"), threshold=0))",
         R"(match_exact(reviews, text_match($[body], "needle"), threshold=0))",
         true},
        {R"(id == 2 && match_all(reviews, text_match($[body], "needle")))",
         R"(id in [2, 3] && match_all(reviews, text_match($[body], "needle")))",
         R"(match_all(reviews, text_match($[body], "needle")))",
         true},
        {R"(id == 2 && not match_any(reviews, text_match($[body], "needle")))",
         R"(id in [2, 3] && not match_any(reviews, text_match($[body], "needle")))",
         R"(not match_any(reviews, text_match($[body], "needle")))",
         true},
        {R"(id == 2 && match_most(reviews, text_match($[body], "needle"), threshold=0))",
         R"(id in [2, 3] && match_most(reviews, text_match($[body], "needle"), threshold=0))",
         R"(match_most(reviews, text_match($[body], "needle"), threshold=0))",
         true},
        {R"(id == 2 && match_any(reviews, text_match($[body], "needle")))",
         R"(id in [2, 3] && match_any(reviews, text_match($[body], "needle")))",
         R"(match_any(reviews, text_match($[body], "needle")))",
         false},
    };
    auto empty_growing = make_uncommitted_growing();
    ASSERT_EQ(empty_growing->GetTextIndex(nullptr, body).get()->Count(), 2);
    for (const auto& ec : empty_cases) {
        SCOPED_TRACE(ec.raw_query);
        auto solo_bytes = handle.Parse(ec.solo_query);
        auto solo_plan = CreateRetrievePlanByExpr(
            schema, solo_bytes.data(), solo_bytes.size());
        auto solo_hits = ExecuteQueryExpr(
            solo_plan->plan_node_->plannodes_->sources().front(),
            empty_growing.get(),
            5,
            MAX_TIMESTAMP,
            ConsistencyLevel::Bounded);
        ASSERT_EQ(solo_hits.size(), 5);
        EXPECT_EQ(bool(solo_hits[2]), ec.expected);

        auto pair_bytes = handle.Parse(ec.pair_query);
        auto pair_plan = CreateRetrievePlanByExpr(
            schema, pair_bytes.data(), pair_bytes.size());
        auto pair_hits = ExecuteQueryExpr(
            pair_plan->plan_node_->plannodes_->sources().front(),
            empty_growing.get(),
            5,
            MAX_TIMESTAMP,
            ConsistencyLevel::Bounded);
        ASSERT_EQ(pair_hits.size(), 5);
        EXPECT_EQ(bool(pair_hits[2]), ec.expected);

        auto raw_bytes = handle.Parse(ec.raw_query);
        auto raw_plan = CreateRetrievePlanByExpr(
            schema, raw_bytes.data(), raw_bytes.size());
        auto raw_node = raw_plan->plan_node_->plannodes_->sources().front();

        auto solo_offset_vec =
            test::gen_filter_res(raw_node.get(),
                                 empty_growing.get(),
                                 5,
                                 MAX_TIMESTAMP,
                                 const_cast<exec::OffsetVector*>(&single_empty),
                                 ConsistencyLevel::Bounded);
        ASSERT_EQ(solo_offset_vec->size(), 1);
        TargetBitmapView solo_vals(solo_offset_vec->GetRawData(), 1);
        TargetBitmapView solo_valid(solo_offset_vec->GetValidRawData(), 1);
        EXPECT_EQ(bool(solo_vals[0]), ec.expected);
        EXPECT_TRUE(bool(solo_valid[0]));

        auto batch_offset_vec =
            test::gen_filter_res(raw_node.get(),
                                 empty_growing.get(),
                                 5,
                                 MAX_TIMESTAMP,
                                 const_cast<exec::OffsetVector*>(&tail_offsets),
                                 ConsistencyLevel::Bounded);
        ASSERT_EQ(batch_offset_vec->size(), tail_offsets.size());
        TargetBitmapView batch_vals(batch_offset_vec->GetRawData(),
                                    tail_offsets.size());
        TargetBitmapView batch_valid(batch_offset_vec->GetValidRawData(),
                                     tail_offsets.size());
        EXPECT_EQ(bool(batch_vals[0]), ec.expected);
        EXPECT_TRUE(bool(batch_valid[0]));
    }
    ASSERT_EQ(empty_growing->GetTextIndex(nullptr, body).get()->Count(), 2);

    // A floor through row 2 covers three rows but only two documents.
    // Including row 3 requires the first document in the pending batch.
    {
        auto bytes = handle.Parse(
            R"(match_any(reviews, text_match($[body], "needle")))");
        auto plan =
            CreateRetrievePlanByExpr(schema, bytes.data(), bytes.size());
        auto node = plan->plan_node_->plannodes_->sources().front();
        auto read = [&](Timestamp guarantee_ts) {
            PlanOptions options;
            options.guarantee_ts = guarantee_ts;
            return ExecuteQueryExprImpl(node,
                                        empty_growing.get(),
                                        5,
                                        MAX_TIMESTAMP,
                                        0,
                                        true,
                                        ConsistencyLevel::Bounded,
                                        options);
        };
        auto old = read(2);
        ASSERT_EQ(old.size(), 5);
        EXPECT_TRUE(old[1]);
        EXPECT_FALSE(old[3]);
        EXPECT_EQ(empty_growing->GetTextIndex(nullptr, body).get()->Count(), 2);
        auto fresh = read(3);
        ASSERT_EQ(fresh.size(), 5);
        EXPECT_TRUE(fresh[3]);
        EXPECT_EQ(empty_growing->GetTextIndex(nullptr, body).get()->Count(), 5);
    }

    // 2. Compound OR/AND and pure-text three-valued semantics across all 5
    // quantifiers (for both sequential and offset execution, across small and
    // full batch sizes).
    struct Expectation {
        std::string query;
        std::vector<bool> uncommitted;
        std::vector<bool> uncommitted_valid;
        std::vector<bool> committed;
    };
    const std::vector<Expectation> compound_cases{
        // The nested AND must preserve uncommitted text as UNKNOWN before
        // the OR and the exact-count quantifier consume it.
        {R"(match_exact(reviews, (text_match($[body], "nonexistent") && $[score] != 999) || $[score] == 1, threshold=1))",
         {false, true, false, true, false},
         {true, true, true, true, false},
         {false, true, false, true, true}},
        {R"(match_any(reviews, text_match($[body], "nonexistent") || $[score] == 1))",
         {false, true, false, true, true},
         {true, true, true, true, true},
         {false, true, false, true, true}},
        {R"(match_any(reviews, $[score] == 1 || text_match($[body], "nonexistent")))",
         {false, true, false, true, true},
         {true, true, true, true, true},
         {false, true, false, true, true}},
        {R"(match_all(reviews, text_match($[body], "nonexistent") || $[score] == 1))",
         {false, true, true, true, false},
         {true, true, true, true, false},
         {false, true, true, true, false}},
        {R"(match_exact(reviews, text_match($[body], "nonexistent") || $[score] == 1, threshold=1))",
         {false, true, false, true, false},
         {true, true, true, true, false},
         {false, true, false, true, true}},
        {R"(match_least(reviews, text_match($[body], "nonexistent") || $[score] == 1, threshold=1))",
         {false, true, false, true, true},
         {true, true, true, true, true},
         {false, true, false, true, true}},
        {R"(match_least(reviews, text_match($[body], "nonexistent") || $[score] == 1, threshold=2))",
         {false, false, false, false, false},
         {true, true, true, true, false},
         {false, false, false, false, false}},
        {R"(match_most(reviews, text_match($[body], "nonexistent") || $[score] == 1, threshold=0))",
         {true, false, true, false, false},
         {true, true, true, true, true},
         {true, false, true, false, false}},
        {R"(match_any(reviews, $[score] == 999 && text_match($[body], "needle")))",
         {false, false, false, false, false},
         {true, true, true, true, true},
         {false, false, false, false, false}},
        {R"(not match_any(reviews, $[score] == 999 && text_match($[body], "needle")))",
         {true, true, true, true, true},
         {true, true, true, true, true},
         {true, true, true, true, true}},
        {R"(match_all(reviews, $[score] == 999 && text_match($[body], "needle")))",
         {false, false, true, false, false},
         {true, true, true, true, true},
         {false, false, true, false, false}},
        {R"(match_exact(reviews, $[score] == 999 && text_match($[body], "needle"), threshold=0))",
         {true, true, true, true, true},
         {true, true, true, true, true},
         {true, true, true, true, true}},
        {R"(match_any(reviews, text_match($[body], "needle")))",
         {false, true, false, false, false},
         {true, true, true, false, false},
         {false, true, false, true, true}},
        {R"(not match_any(reviews, text_match($[body], "needle")))",
         {true, false, true, false, false},
         {true, true, true, false, false},
         {true, false, true, false, false}},
        {R"(match_exact(reviews, text_match($[body], "needle"), threshold=2))",
         {false, false, false, false, false},
         {true, true, true, true, false},
         {false, false, false, false, false}},
        {R"(match_most(reviews, text_match($[body], "needle"), threshold=1))",
         {true, true, true, true, false},
         {true, true, true, true, false},
         {true, true, true, true, true}},
    };

    const exec::OffsetVector all_offsets{4, 3, 2, 1, 0};
    SegmentGrowingPtr growing;
    for (const int64_t batch_sz : {int64_t(16), int64_t(2)}) {
        growing = make_uncommitted_growing();
        const auto saved_bs = EXEC_EVAL_EXPR_BATCH_SIZE.exchange(batch_sz);
        auto bs_guard = folly::makeGuard(
            [&] { EXEC_EVAL_EXPR_BATCH_SIZE.store(saved_bs); });
        for (const auto& tc : compound_cases) {
            SCOPED_TRACE(
                fmt::format("batch_sz={} query={}", batch_sz, tc.query));
            auto bytes = handle.Parse(tc.query);
            auto plan =
                CreateRetrievePlanByExpr(schema, bytes.data(), bytes.size());
            auto node = plan->plan_node_->plannodes_->sources().front();
            auto hits = ExecuteQueryExpr(node,
                                         growing.get(),
                                         5,
                                         MAX_TIMESTAMP,
                                         ConsistencyLevel::Bounded);
            ASSERT_EQ(hits.size(), 5);
            for (int64_t i = 0; i < 5; ++i) {
                EXPECT_EQ(bool(hits[i]), tc.uncommitted[i]);
            }

            auto offset_batch = test::gen_filter_res(
                node.get(),
                growing.get(),
                5,
                MAX_TIMESTAMP,
                const_cast<exec::OffsetVector*>(&all_offsets),
                ConsistencyLevel::Bounded);
            ASSERT_EQ(offset_batch->size(), all_offsets.size());
            TargetBitmapView values(offset_batch->GetRawData(),
                                    offset_batch->size());
            TargetBitmapView valid(offset_batch->GetValidRawData(),
                                   offset_batch->size());
            for (size_t i = 0; i < all_offsets.size(); ++i) {
                const auto row = all_offsets[i];
                EXPECT_EQ(bool(values[i]), tc.uncommitted[row]);
                EXPECT_EQ(bool(valid[i]), tc.uncommitted_valid[row]);
            }
        }
        ASSERT_EQ(growing->GetTextIndex(nullptr, body).get()->Count(), 2);
    }

    // The first Strong predicate must also refresh compound text filters.
    for (size_t idx_case = 0; idx_case < compound_cases.size(); ++idx_case) {
        const auto& tc = compound_cases[idx_case];
        SCOPED_TRACE(tc.query);
        auto bytes = handle.Parse(tc.query);
        auto plan =
            CreateRetrievePlanByExpr(schema, bytes.data(), bytes.size());
        auto node = plan->plan_node_->plannodes_->sources().front();
        auto hits = ExecuteQueryExpr(node, growing.get(), 5, MAX_TIMESTAMP);
        if (idx_case == 0) {
            ASSERT_EQ(growing->GetTextIndex(nullptr, body).get()->Count(), 5);
        }
        ASSERT_EQ(hits.size(), 5);
        for (int64_t i = 0; i < 5; ++i) {
            EXPECT_EQ(bool(hits[i]), tc.committed[i]);
        }

        auto offset_batch =
            test::gen_filter_res(node.get(),
                                 growing.get(),
                                 5,
                                 MAX_TIMESTAMP,
                                 const_cast<exec::OffsetVector*>(&all_offsets));
        ASSERT_EQ(offset_batch->size(), all_offsets.size());
        TargetBitmapView values(offset_batch->GetRawData(),
                                offset_batch->size());
        TargetBitmapView valid(offset_batch->GetValidRawData(),
                               offset_batch->size());
        for (size_t i = 0; i < all_offsets.size(); ++i) {
            const auto row = all_offsets[i];
            EXPECT_EQ(bool(values[i]), tc.committed[row]);
            EXPECT_TRUE(bool(valid[i]));
        }
    }
}

INSTANTIATE_TEST_SUITE_P(StorageFormats,
                         MatchExprStructText,
                         ::testing::Combine(::testing::Bool(),
                                            ::testing::Bool()));

namespace {

void
AddElemNullSubField(Schema& schema,
                    const std::string& name,
                    FieldId fid,
                    proto::schema::DataType elem_type,
                    bool nullable) {
    proto::schema::FieldSchema field;
    field.set_fieldid(fid.get());
    field.set_name(name);
    field.set_data_type(proto::schema::DataType::Array);
    field.set_element_type(elem_type);
    field.set_nullable(nullable);
    field.set_element_nullable(true);
    schema.AddField(FieldMeta::ParseFrom(field));
}

SchemaPtr
MakeStorageSchemaWithSysFields(const Schema& schema) {
    auto storage_proto = schema.ToProto();
    for (auto [id, name] : {std::pair{RowFieldID, "RowID"},
                            std::pair{TimestampFieldID, "Timestamp"}}) {
        auto* system = storage_proto.add_fields();
        system->set_fieldid(id.get());
        system->set_name(name);
        system->set_data_type(proto::schema::DataType::Int64);
    }
    return Schema::ParseFrom(storage_proto);
}

template <typename BuilderT, typename ValT>
std::shared_ptr<arrow::Array>
BuildElemNullableList(
    const FieldMeta& meta,
    const std::vector<std::optional<std::vector<std::optional<ValT>>>>& rows) {
    auto child = std::make_shared<BuilderT>();
    arrow::ListBuilder list(
        arrow::default_memory_pool(), child, GetArrowDataType(meta));
    for (const auto& row : rows) {
        if (!row.has_value()) {
            EXPECT_TRUE(list.AppendNull().ok());
            continue;
        }
        EXPECT_TRUE(list.Append().ok());
        for (const auto& elem : *row) {
            EXPECT_TRUE(elem.has_value() ? child->Append(*elem).ok()
                                         : child->AppendNull().ok());
        }
    }
    return list.Finish().ValueOrDie();
}

FieldDataPtr
MakeArrayFieldData(const FieldMeta& meta,
                   const std::shared_ptr<arrow::Array>& col) {
    auto fd = storage::CreateFieldData(DataType::ARRAY,
                                       DataType::NONE,
                                       meta.is_nullable(),
                                       1,
                                       0,
                                       meta.get_array_type_schema());
    fd->FillFieldData(col);
    return fd;
}

SegmentSealedUPtr
OpenElemNullableV3Segment(const SchemaPtr& storage_schema,
                          const std::string& path,
                          int64_t version,
                          int64_t seg_id,
                          int64_t num_rows) {
    proto::segcore::SegmentLoadInfo info;
    info.set_collectionid(1);
    info.set_partitionid(2);
    info.set_segmentid(seg_id);
    info.set_storageversion(STORAGE_V3);
    info.set_num_of_rows(num_rows);
    info.set_manifest_path(
        nlohmann::json{{"base_path", path}, {"ver", version}}.dump());
    auto seg = CreateSealedSegment(storage_schema, empty_index_meta, seg_id);
    seg->SetLoadInfo(info);
    tracer::TraceContext trace;
    seg->Load(trace, nullptr);
    return seg;
}

void
InstallNestedScalarIndex30(SegmentSealed& seg,
                           int64_t seg_id,
                           int64_t num_rows,
                           const FieldMeta& field_meta,
                           const FieldDataPtr& fd,
                           const char* index_type,
                           int64_t bid,
                           const std::string& manifest_path = "") {
    auto cm = storage::RemoteChunkManagerSingleton::GetInstance()
                  .GetRemoteChunkManager();
    auto fs = segcore::GetDefaultArrowFileSystem();
    auto pb_schema = field_meta.ToProto();
    const auto fid = field_meta.get_id().get();
    storage::FieldDataMeta fm_meta{1, 2, seg_id, fid, pb_schema};
    storage::IndexMeta idx_meta{seg_id, fid, bid, 1};
    storage::FileManagerContext ctx(fm_meta, idx_meta, cm, fs);
    auto loon_props = std::make_shared<milvus_storage::api::Properties>();
    milvus_storage::api::SetValue(
        *loon_props, PROPERTY_FS_STORAGE_TYPE, LOON_FS_TYPE_LOCAL);
    milvus_storage::api::SetValue(
        *loon_props, PROPERTY_FS_ROOT_PATH, kLoonLocalFSRootPath);
    ctx.set_loon_ffi_properties(loon_props);

    index::CreateIndexInfo ci{};
    ci.field_type = DataType::ARRAY;
    ci.index_type = index_type;
    ci.field_name = pb_schema.name();
    ci.scalar_index_engine_version = 6;
    ci.tantivy_index_version = index::TANTIVY_INDEX_LATEST_VERSION;

    auto idx = index::IndexFactory::GetInstance().CreateIndex(ci, ctx);
    if (std::string_view(index_type) == index::HYBRID_INDEX_TYPE) {
        Config hcfg;
        hcfg[STORAGE_VERSION_KEY] = STORAGE_V3;
        hcfg[SEGMENT_MANIFEST_KEY] = manifest_path;
        hcfg[DATA_TYPE_KEY] = DataType::ARRAY;
        hcfg[ELEMENT_TYPE_KEY] = field_meta.get_element_type();
        hcfg[INDEX_NUM_ROWS_KEY] = num_rows;
        hcfg[index::SCALAR_INDEX_ENGINE_VERSION] = 6;
        hcfg["bitmap_cardinality_limit"] = "2";
        idx->Build(hcfg);
    } else if (field_meta.get_element_type() == DataType::INT64) {
        auto* s = dynamic_cast<index::ScalarIndex<int64_t>*>(idx.get());
        ASSERT_NE(s, nullptr);
        s->BuildWithFieldData({fd});
    } else if (field_meta.get_element_type() == DataType::INT8) {
        auto* s = dynamic_cast<index::ScalarIndex<int8_t>*>(idx.get());
        ASSERT_NE(s, nullptr);
        s->BuildWithFieldData({fd});
    } else {
        auto* s = dynamic_cast<index::ScalarIndex<std::string>*>(idx.get());
        ASSERT_NE(s, nullptr);
        s->BuildWithFieldData({fd});
    }
    auto files = idx->UploadUnified({})->GetIndexFiles();

    LoadIndexInfo load_info{};
    load_info.collection_id = 1;
    load_info.partition_id = 2;
    load_info.segment_id = seg_id;
    load_info.field_id = fid;
    load_info.field_type = DataType::ARRAY;
    load_info.element_type = field_meta.get_element_type();
    load_info.schema = pb_schema;
    load_info.index_id = bid;
    load_info.index_build_id = bid;
    load_info.index_version = 1;
    load_info.num_rows = num_rows;
    load_info.warmup_policy = "disable";
    load_info.index_files = std::move(files);
    load_info.index_params = {{index::INDEX_TYPE, index_type},
                              {index::SCALAR_INDEX_ENGINE_VERSION, "6"},
                              {milvus::LOAD_PRIORITY, "HIGH"}};
    tracer::TraceContext trace{};
    segcore::LoadIndexData(trace, &load_info);
    ASSERT_FALSE(load_info.skipped);
    seg.LoadIndex(load_info);
}

struct ElemNullRetrieveCase {
    const char* query;
    std::vector<int64_t> offsets;
    std::vector<std::vector<int32_t>> elems = {};
};

void
AssertElemNullRetrieveCases(SegmentInternalInterface& seg,
                            const SchemaPtr& schema,
                            ScopedSchemaHandle& handle,
                            const std::vector<ElemNullRetrieveCase>& cases,
                            int64_t batch_size) {
    const auto saved = EXEC_EVAL_EXPR_BATCH_SIZE.load();
    EXEC_EVAL_EXPR_BATCH_SIZE.store(batch_size);
    auto guard =
        folly::makeGuard([saved] { EXEC_EVAL_EXPR_BATCH_SIZE.store(saved); });
    for (const auto& c : cases) {
        SCOPED_TRACE(c.query);
        auto bytes = handle.Parse(c.query);
        auto plan =
            CreateRetrievePlanByExpr(schema, bytes.data(), bytes.size());
        auto res = seg.Retrieve(
            nullptr, plan.get(), MAX_TIMESTAMP, DEFAULT_MAX_OUTPUT_SIZE, false);
        EXPECT_EQ(
            std::vector<int64_t>(res->offset().begin(), res->offset().end()),
            c.offsets);
        EXPECT_EQ(res->element_level(), !c.elems.empty());
        std::vector<std::vector<int32_t>> actual_elems;
        for (int i = 0; i < res->element_indices_size(); ++i) {
            const auto& idx = res->element_indices(i).indices();
            actual_elems.emplace_back(idx.begin(), idx.end());
        }
        EXPECT_EQ(actual_elems, c.elems);
    }
}

}  // namespace

TEST(MatchExprElementNullableScalarIndex,
     SealedIndexMatchesRawDataThreeValuedLogic) {
    auto schema = std::make_shared<Schema>();
    const auto pk = schema->AddDebugField("id", DataType::INT64);
    schema->set_primary_field_id(pk);

    const FieldId score_fid(220);
    const FieldId tag_fid(221);
    const FieldId tiny_fid(222);
    AddElemNullSubField(*schema,
                        "reviews[score]",
                        score_fid,
                        proto::schema::DataType::Int64,
                        true);
    AddElemNullSubField(*schema,
                        "reviews[tag]",
                        tag_fid,
                        proto::schema::DataType::VarChar,
                        false);
    AddElemNullSubField(*schema,
                        "reviews[tiny]",
                        tiny_fid,
                        proto::schema::DataType::Int8,
                        true);

    // 5 rows:
    //  row 0: [10, null, 20] / ["good", null, "bad"]
    //  row 1: [null, null]   / [null, "good"]
    //  row 2: []             / []
    //  row 3: null parent    / []
    //  row 4: [20, 30]       / ["gold", null]
    constexpr int64_t n = 5;
    auto storage_schema = MakeStorageSchemaWithSysFields(*schema);

    arrow::Int64Builder id_builder;
    ASSERT_TRUE(
        id_builder.AppendValues(std::vector<int64_t>{100, 101, 102, 103, 104})
            .ok());
    auto ids_col = id_builder.Finish().ValueOrDie();

    auto score_col = BuildElemNullableList<arrow::Int64Builder, int64_t>(
        (*schema)[score_fid],
        {std::vector<std::optional<int64_t>>{10, std::nullopt, 20},
         std::vector<std::optional<int64_t>>{std::nullopt, std::nullopt},
         std::vector<std::optional<int64_t>>{},
         std::nullopt,
         std::vector<std::optional<int64_t>>{20, 30}});
    auto tiny_col = BuildElemNullableList<arrow::Int8Builder, int8_t>(
        (*schema)[tiny_fid],
        {std::vector<std::optional<int8_t>>{10, std::nullopt, 20},
         std::vector<std::optional<int8_t>>{std::nullopt, std::nullopt},
         std::vector<std::optional<int8_t>>{},
         std::nullopt,
         std::vector<std::optional<int8_t>>{20, 30}});
    auto tag_col = BuildElemNullableList<arrow::StringBuilder, std::string>(
        (*schema)[tag_fid],
        {std::vector<std::optional<std::string>>{"good", std::nullopt, "bad"},
         std::vector<std::optional<std::string>>{std::nullopt, "good"},
         std::vector<std::optional<std::string>>{},
         std::vector<std::optional<std::string>>{},
         std::vector<std::optional<std::string>>{"gold", std::nullopt}});

    arrow::ArrayVector columns;
    for (const auto id : storage_schema->get_field_ids()) {
        if (id == score_fid) {
            columns.push_back(score_col);
        } else if (id == tiny_fid) {
            columns.push_back(tiny_col);
        } else if (id == tag_fid) {
            columns.push_back(tag_col);
        } else {
            columns.push_back(ids_col);
        }
    }
    auto batch = arrow::RecordBatch::Make(
        storage_schema->ConvertToLoonArrowSchema(), n, std::move(columns));
    const auto path = TestRemotePath + "/struct-elem-null-scalar-index";
    auto version = test::WriteRecordBatchesToV3(
        storage_schema,
        path,
        {batch},
        test::GenerateColumnGroupPattern(storage_schema));
    const auto manifest_path =
        nlohmann::json{{"base_path", path}, {"ver", version}}.dump();

    const std::vector<std::string> queries = {
        "match_any(reviews, $[score] == 10)",
        "match_any(reviews, $[score] != 10)",
        "match_any(reviews, $[score] not in [10, 30])",
        "match_any(reviews, $[score] > 15)",
        "match_any(reviews, $[score] IS NULL)",
        "match_any(reviews, $[score] IS NOT NULL)",
        "match_all(reviews, $[score] > 5)",
        "match_all(reviews, $[score] != 99)",
        "match_exact(reviews, $[score] IS NULL, threshold=1)",
        "match_any(reviews, $[tag] == \"good\")",
        "match_any(reviews, $[tag] like \"go%\")",
        "match_any(reviews, $[tag] IS NULL)",
        "not match_any(reviews, $[score] == 10)",
    };

    ScopedSchemaHandle handle(*schema);
    struct Expected {
        TargetBitmap bits;
        TargetBitmap valid;
    };
    auto eval_all = [&](SegmentInternalInterface& seg) {
        std::vector<Expected> out;
        out.reserve(queries.size());
        exec::OffsetVector all_offsets{0, 1, 2, 3, 4};
        for (const auto& q : queries) {
            auto bytes = handle.Parse(q);
            auto plan =
                CreateRetrievePlanByExpr(schema, bytes.data(), bytes.size());
            auto node = plan->plan_node_->plannodes_->sources().front();
            auto res = test::gen_filter_res(
                node.get(), &seg, n, MAX_TIMESTAMP, &all_offsets);
            TargetBitmap bits(n);
            TargetBitmap valid(n);
            TargetBitmapView bv(res->GetRawData(), n);
            TargetBitmapView vv(res->GetValidRawData(), n);
            for (int64_t i = 0; i < n; ++i) {
                bits[i] = bv[i];
                valid[i] = vv[i];
            }
            out.push_back({std::move(bits), std::move(valid)});
        }
        return out;
    };

    const std::vector<ElemNullRetrieveCase> batched_cases = {
        {"reviews[tiny] == [20, 30] && id >= 100", {4}},
        {"reviews[tiny] != [20, 30] && id >= 100", {0, 1, 2}},
        {"id >= 100 && match_any(reviews, $[tiny] < 200)", {0, 4}},
        {"id >= 100 && match_any(reviews, 200 < $[tiny] < 300)", {}},
        {"id >= 100 && match_any(reviews, not (200 < $[tiny] < 300))", {0, 4}},
        {"element_filter(reviews, $[tiny] < 200)", {0, 4}, {{0, 2}, {0, 1}}},
        {"id in [100, 101, 104] && element_filter(reviews, $[tiny] < 200)",
         {0, 4},
         {{0, 2}, {0, 1}}},
        {"match_any(reviews, $[score] IS NULL)", {0, 1}},
        {"match_any(reviews, $[score] IS NOT NULL)", {0, 4}},
        {"match_all(reviews, $[score] IS NULL)", {1, 2}},
        {"match_any(reviews, $[score] IS NULL || $[score] == 30)", {0, 1, 4}},
        {"match_any(reviews, $[tag] IS NULL && $[score] == 30)", {4}},
        {"id in [100, 101, 104] && match_any(reviews, $[score] IS NULL)",
         {0, 1}},
        {"element_filter(reviews, $[score] IS NULL)", {0, 1}, {{1}, {0, 1}}},
        {"element_filter(reviews, $[tag] IS NOT NULL && $[score] >= 20)",
         {0, 4},
         {{2}, {0}}},
        {"id == 100 && element_filter(reviews, $[score] IS NULL)", {0}, {{1}}},
    };

    auto baseline_seg =
        OpenElemNullableV3Segment(storage_schema, path, version, 4, n);
    const auto baseline = eval_all(*baseline_seg);
    AssertElemNullRetrieveCases(
        *baseline_seg, schema, handle, batched_cases, 2);

    auto score_fd = MakeArrayFieldData((*schema)[score_fid], score_col);
    auto tiny_fd = MakeArrayFieldData((*schema)[tiny_fid], tiny_col);
    auto tag_fd = MakeArrayFieldData((*schema)[tag_fid], tag_col);

    int64_t bid = 9600;
    for (const auto* index_type : {index::BITMAP_INDEX_TYPE,
                                   index::INVERTED_INDEX_TYPE,
                                   index::ASCENDING_SORT,
                                   index::HYBRID_INDEX_TYPE}) {
        SCOPED_TRACE(index_type);
        auto seg =
            OpenElemNullableV3Segment(storage_schema, path, version, 4, n);
        for (const auto& [fid, fd] : {std::pair{score_fid, score_fd},
                                      std::pair{tiny_fid, tiny_fd},
                                      std::pair{tag_fid, tag_fd}}) {
            InstallNestedScalarIndex30(*seg,
                                       4,
                                       n,
                                       (*schema)[fid],
                                       fd,
                                       index_type,
                                       bid++,
                                       manifest_path);
        }
        const auto actual = eval_all(*seg);
        ASSERT_EQ(actual.size(), baseline.size());
        for (size_t qi = 0; qi < queries.size(); ++qi) {
            SCOPED_TRACE(queries[qi]);
            for (int64_t r = 0; r < n; ++r) {
                EXPECT_EQ(bool(actual[qi].bits[r]), bool(baseline[qi].bits[r]))
                    << "row=" << r;
                EXPECT_EQ(bool(actual[qi].valid[r]),
                          bool(baseline[qi].valid[r]))
                    << "row=" << r;
            }
        }
        AssertElemNullRetrieveCases(*seg, schema, handle, batched_cases, 2);

        // Verify element-level IS NULL / IS NOT NULL select the nested scalar
        // index, while row-level IS NULL still rejects element-domain indexes.
        auto compile_filter = [&](const std::string& expr_str) {
            auto bytes = handle.Parse(expr_str);
            auto plan =
                CreateRetrievePlanByExpr(schema, bytes.data(), bytes.size());
            auto filter = std::dynamic_pointer_cast<const plan::FilterBitsNode>(
                plan->plan_node_->plannodes_->sources().front());
            EXPECT_NE(filter, nullptr);
            return filter->filter();
        };
        for (const std::string& expr_str : {
                 "match_any(reviews, $[score] IS NULL)",
                 "match_any(reviews, $[score] IS NOT NULL)",
                 "match_any(reviews, $[tag] IS NULL)",
             }) {
            SCOPED_TRACE(expr_str);
            exec::QueryContext qctx(
                "elem_null_path", seg.get(), n, MAX_TIMESTAMP);
            exec::ExecContext ectx(&qctx);
            exec::ExprSet exprs({compile_filter(expr_str)}, &ectx);
            auto leaf = exprs.expr(0)->GetInputsRef().front();
            auto* seg_expr = dynamic_cast<exec::SegmentExpr*>(leaf.get());
            ASSERT_NE(seg_expr, nullptr);
            EXPECT_TRUE(leaf->CanUseNestedIndex());
            EXPECT_EQ(seg_expr->GetExecPath(), exec::ExprExecPath::ScalarIndex);
        }
        {
            exec::QueryContext qctx(
                "elem_null_compound", seg.get(), n, MAX_TIMESTAMP);
            exec::ExecContext ectx(&qctx);
            exec::ExprSet exprs(
                {compile_filter(
                    "match_any(reviews, $[score] IS NULL || $[score] == 20)")},
                &ectx);
            auto child = exprs.expr(0)->GetInputsRef().front();
            ASSERT_EQ(child->GetInputsRef().size(), 2);
            for (const auto& leaf : child->GetInputsRef()) {
                auto* seg_expr = dynamic_cast<exec::SegmentExpr*>(leaf.get());
                ASSERT_NE(seg_expr, nullptr);
                EXPECT_TRUE(leaf->CanUseNestedIndex());
                EXPECT_EQ(seg_expr->GetExecPath(),
                          exec::ExprExecPath::ScalarIndex);
            }
        }
        {
            exec::QueryContext qctx(
                "row_null_rejects_nested", seg.get(), n, MAX_TIMESTAMP);
            exec::ExecContext ectx(&qctx);
            auto row_null_expr = std::make_shared<expr::NullExpr>(
                expr::ColumnInfo(
                    score_fid, DataType::ARRAY, DataType::INT64, {}, true),
                proto::plan::NullExpr_NullOp_IsNull);
            exec::ExprSet exprs({row_null_expr}, &ectx);
            auto leaf = exprs.expr(0);
            auto* seg_expr = dynamic_cast<exec::SegmentExpr*>(leaf.get());
            ASSERT_NE(seg_expr, nullptr);
            EXPECT_FALSE(leaf->CanUseNestedIndex());
            EXPECT_EQ(seg_expr->GetExecPath(), exec::ExprExecPath::RawData);
        }
    }
}

TEST(MatchExprElementNullableScalarIndex,
     NullExprReadsIndexValidityNotRawColumn) {
    auto schema = std::make_shared<Schema>();
    const auto pk = schema->AddDebugField("id", DataType::INT64);
    schema->set_primary_field_id(pk);
    const FieldId score_fid(230);
    AddElemNullSubField(*schema,
                        "reviews[score]",
                        score_fid,
                        proto::schema::DataType::Int64,
                        false);

    // Raw storage has ZERO null elements; the installed index has nulls at
    // row 0 elem 1 and row 2 elem 0 across empty row 1.
    constexpr int64_t n = 3;
    auto storage_schema = MakeStorageSchemaWithSysFields(*schema);

    arrow::Int64Builder id_builder;
    ASSERT_TRUE(id_builder.AppendValues(std::vector<int64_t>{10, 11, 12}).ok());
    auto ids_col = id_builder.Finish().ValueOrDie();

    auto raw_score_col = BuildElemNullableList<arrow::Int64Builder, int64_t>(
        (*schema)[score_fid],
        {std::vector<std::optional<int64_t>>{10, 20, 30},
         std::vector<std::optional<int64_t>>{},
         std::vector<std::optional<int64_t>>{40, 50}});
    auto idx_score_col = BuildElemNullableList<arrow::Int64Builder, int64_t>(
        (*schema)[score_fid],
        {std::vector<std::optional<int64_t>>{10, std::nullopt, 30},
         std::vector<std::optional<int64_t>>{},
         std::vector<std::optional<int64_t>>{std::nullopt, 50}});

    arrow::ArrayVector columns;
    for (const auto id : storage_schema->get_field_ids()) {
        columns.push_back(id == score_fid ? raw_score_col : ids_col);
    }
    auto batch = arrow::RecordBatch::Make(
        storage_schema->ConvertToLoonArrowSchema(), n, std::move(columns));
    const auto path = TestRemotePath + "/struct-elem-null-index-sentinel";
    auto version = test::WriteRecordBatchesToV3(
        storage_schema,
        path,
        {batch},
        test::GenerateColumnGroupPattern(storage_schema));

    auto idx_fd = MakeArrayFieldData((*schema)[score_fid], idx_score_col);
    ScopedSchemaHandle handle(*schema);
    const std::vector<ElemNullRetrieveCase> seq_cases = {
        {"match_any(reviews, $[score] IS NULL)", {0, 2}},
        {"match_all(reviews, $[score] IS NOT NULL)", {1}},
        {"element_filter(reviews, $[score] IS NULL)", {0, 2}, {{1}, {0}}},
    };

    int64_t bid = 9700;
    for (const auto* index_type :
         {index::BITMAP_INDEX_TYPE, index::INVERTED_INDEX_TYPE}) {
        SCOPED_TRACE(index_type);
        auto seg =
            OpenElemNullableV3Segment(storage_schema, path, version, 5, n);
        InstallNestedScalarIndex30(
            *seg, 5, n, (*schema)[score_fid], idx_fd, index_type, bid++);

        // 1. Sequential multi-batch (batch_size=1 crosses empty row 1).
        AssertElemNullRetrieveCases(*seg, schema, handle, seq_cases, 1);

        // 2. Offset-input evaluation (input != nullptr) must also read
        //    indexed element validity rather than raw column chunks.
        auto bytes = handle.Parse("match_any(reviews, $[score] IS NULL)");
        auto plan =
            CreateRetrievePlanByExpr(schema, bytes.data(), bytes.size());
        auto node = plan->plan_node_->plannodes_->sources().front();
        for (const exec::OffsetVector offsets :
             {exec::OffsetVector{0, 2}, exec::OffsetVector{2}}) {
            auto offs = offsets;
            auto res = test::gen_filter_res(
                node.get(), seg.get(), n, MAX_TIMESTAMP, &offs);
            TargetBitmapView bv(res->GetRawData(), offs.size());
            TargetBitmapView vv(res->GetValidRawData(), offs.size());
            for (size_t i = 0; i < offs.size(); ++i) {
                EXPECT_TRUE(bool(bv[i])) << "row=" << offs[i];
                EXPECT_TRUE(bool(vv[i])) << "row=" << offs[i];
            }
        }
    }
}
