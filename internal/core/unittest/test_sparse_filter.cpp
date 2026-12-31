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

#include <algorithm>
#include <atomic>
#include <cmath>
#include <cstdint>
#include <filesystem>
#include <limits>
#include <memory>
#include <string>
#include <thread>
#include <unordered_map>
#include <utility>
#include <vector>

#include "common/Common.h"
#include "common/QueryInfo.h"
#include "common/Schema.h"
#include "common/Types.h"
#include "common/Vector.h"
#include "exec/QueryContext.h"
#include "exec/Task.h"
#include "exec/expression/ExprCache.h"
#include "expr/ITypeExpr.h"
#include "index/BitmapIndex.h"
#include "index/InvertedIndexTantivy.h"
#include "index/ScalarIndex.h"
#include "index/ScalarIndexSort.h"
#include "knowhere/comp/index_param.h"
#include "pb/plan.pb.h"
#include "plan/PlanNode.h"
#include "query/PlanImpl.h"
#include "segcore/SegmentGrowing.h"
#include "segcore/SegmentGrowingImpl.h"
#include "segcore/SegmentSealed.h"
#include "segcore/Types.h"
#include "test_utils/DataGen.h"
#include "test_utils/cachinglayer_test_utils.h"
#include "test_utils/storage_test_utils.h"

namespace milvus::exec {
namespace {

using namespace milvus::segcore;

class ScopedFilterMapConfig {
 public:
    explicit ScopedFilterMapConfig(FilterMapConfig cfg)
        : prev_(GetDefaultFilterMapConfig()) {
        EXPECT_TRUE(SetDefaultFilterMapConfig(cfg));
    }

    ~ScopedFilterMapConfig() {
        SetDefaultFilterMapConfig(prev_);
    }

 private:
    FilterMapConfig prev_;
};

class ScopedExprResCache {
 public:
    explicit ScopedExprResCache(const CacheConfig& cfg) {
        ExprResCacheManager::Instance().Clear();
        EXPECT_TRUE(ExprResCacheManager::Instance().SetConfig(cfg));
        ExprResCacheManager::SetEnabled(true);
    }

    ~ScopedExprResCache() {
        ExprResCacheManager::SetEnabled(false);
        ExprResCacheManager::Instance().Clear();
    }
};

expr::TypedExprPtr
MakeInt64UnaryExpr(FieldId fid,
                   proto::plan::OpType op,
                   int64_t value,
                   DataType dt = DataType::INT64) {
    expr::ColumnInfo col(fid, dt);
    proto::plan::GenericValue val;
    val.set_int64_val(value);
    return std::make_shared<expr::UnaryRangeFilterExpr>(
        col, op, val, std::vector<proto::plan::GenericValue>{});
}

expr::TypedExprPtr
MakeInt64BinaryRangeExpr(
    FieldId fid, int64_t lo, bool lo_inc, int64_t hi, bool hi_inc) {
    expr::ColumnInfo col(fid, DataType::INT64);
    proto::plan::GenericValue lo_val;
    lo_val.set_int64_val(lo);
    proto::plan::GenericValue hi_val;
    hi_val.set_int64_val(hi);
    return std::make_shared<expr::BinaryRangeFilterExpr>(
        col, lo_val, hi_val, lo_inc, hi_inc);
}

expr::TypedExprPtr
MakeInt64InExpr(FieldId fid, const std::vector<int64_t>& terms) {
    expr::ColumnInfo col(fid, DataType::INT64);
    std::vector<proto::plan::GenericValue> vals;
    vals.reserve(terms.size());
    for (int64_t v : terms) {
        proto::plan::GenericValue gv;
        gv.set_int64_val(v);
        vals.push_back(std::move(gv));
    }
    return std::make_shared<expr::TermFilterExpr>(col, vals);
}

expr::TypedExprPtr
MakeVarcharInExpr(FieldId fid, const std::vector<std::string>& terms) {
    expr::ColumnInfo col(fid, DataType::VARCHAR);
    std::vector<proto::plan::GenericValue> vals;
    vals.reserve(terms.size());
    for (const auto& s : terms) {
        proto::plan::GenericValue gv;
        gv.set_string_val(s);
        vals.push_back(std::move(gv));
    }
    return std::make_shared<expr::TermFilterExpr>(col, vals);
}

ColumnVectorPtr
RunFilterAndMvcc(
    const SegmentInternalInterface* segment,
    int64_t active_count,
    const expr::TypedExprPtr& filter_expr,
    Timestamp query_ts = MAX_TIMESTAMP,
    Timestamp collection_ttl = 0,
    bool enable_expr_cache = false,
    std::shared_ptr<const SegmentReadSnapshot> snapshot = nullptr) {
    auto filter_node =
        std::make_shared<plan::FilterBitsNode>("filter_1", filter_expr);
    auto mvcc_node = std::make_shared<plan::MvccNode>(
        "mvcc_1", std::vector<plan::PlanNodePtr>{filter_node});
    auto plan = plan::PlanFragment(mvcc_node);

    auto query_ctx = std::make_shared<QueryContext>(
        "test_sparse_pipeline",
        segment,
        active_count,
        query_ts,
        collection_ttl,
        0,
        query::PlanOptions{false},
        std::make_shared<QueryConfig>(
            std::unordered_map<std::string, std::string>{}));
    query_ctx->set_enable_expr_cache(enable_expr_cache);
    if (!snapshot && segment->type() == SegmentType::Sealed) {
        snapshot = segment->CaptureReadSnapshot();
    }
    if (snapshot) {
        query_ctx->set_read_snapshot(std::move(snapshot));
    }

    auto task = Task::Create("task_sparse_pipeline", plan, 0, query_ctx);
    RowVectorPtr last_output;
    while (auto out = task->Next()) {
        last_output = out;
    }
    if (!last_output) {
        return nullptr;
    }
    return std::dynamic_pointer_cast<ColumnVector>(last_output->child(0));
}

void
ExpectFilteredColumnsEqual(const ColumnVectorPtr& actual,
                           const ColumnVectorPtr& expected) {
    ASSERT_NE(actual, nullptr);
    ASSERT_NE(expected, nullptr);
    ASSERT_EQ(actual->size(), expected->size());
    TargetBitmapView rhs_view(expected->GetRawData(), expected->size());
    if (actual->HasSparseValidIds()) {
        const auto& ids = *actual->GetSparseValidIds();
        EXPECT_TRUE(std::is_sorted(ids.begin(), ids.end()));
        EXPECT_EQ(std::adjacent_find(ids.begin(), ids.end()), ids.end());
        EXPECT_EQ(ids.size(), expected->size() - rhs_view.count());
        for (size_t row = 0; row < actual->size(); ++row) {
            const bool in_sparse = std::binary_search(
                ids.begin(), ids.end(), static_cast<int32_t>(row));
            ASSERT_EQ(!in_sparse, rhs_view[row]) << "mismatch at row " << row;
        }
    } else {
        TargetBitmapView lhs_view(actual->GetRawData(), actual->size());
        EXPECT_EQ(lhs_view.count(), rhs_view.count());
        for (size_t row = 0; row < actual->size(); ++row) {
            ASSERT_EQ(lhs_view[row], rhs_view[row])
                << "mismatch at row " << row;
        }
    }
}

TEST(SparseFilterUnitTest, ConfigValidationNormalizationAndConcurrentRead) {
    FilterMapConfig prev = GetDefaultFilterMapConfig();
    EXPECT_FALSE(SetDefaultFilterMapConfig({true, -1, 0.004}));
    EXPECT_FALSE(SetDefaultFilterMapConfig({true, 1000, -0.1}));
    EXPECT_FALSE(SetDefaultFilterMapConfig({true, 1000, 1.5}));
    EXPECT_FALSE(SetDefaultFilterMapConfig(
        {true, 1000, std::numeric_limits<double>::quiet_NaN()}));
    EXPECT_TRUE(SetDefaultFilterMapConfig(prev));

    FilterMapConfig cfg{true, 1000, 0.005};
    EXPECT_FALSE(cfg.ExceptionCap(999).has_value());
    ASSERT_TRUE(cfg.ExceptionCap(2000).has_value());
    EXPECT_EQ(*cfg.ExceptionCap(2000), 10u);
    EXPECT_FALSE(
        cfg.ExceptionCap(static_cast<size_t>(INT32_MAX) + 1).has_value());

    // Unsorted, duplicate, and out-of-bounds IDs normalize cleanly.
    std::vector<int32_t> raw = {19, -3, 7, 100, 2, 7, 19, 0};
    EXPECT_TRUE(index::NormalizeSparseValidIds(raw, 50, 4));
    EXPECT_EQ(raw, (std::vector<int32_t>{0, 2, 7, 19}));

    std::vector<int32_t> over = {9, 4, 1, 7, 2};
    EXPECT_FALSE(index::NormalizeSparseValidIds(over, 50, 4));
    EXPECT_TRUE(over.empty());

    // Concurrent AllTrue/AllFalse + lazy dense materialization on ColumnVector.
    auto ids = std::make_shared<const std::vector<int32_t>>(
        std::vector<int32_t>{3, 17, 63, 64, 129});
    auto col = ColumnVector::FromSortedValidIds(256, ids);
    ASSERT_TRUE(col->HasSparseValidIds());
    EXPECT_FALSE(col->AllTrue());
    EXPECT_FALSE(col->AllFalse());

    auto empty_col = ColumnVector::FromSortedValidIds(
        128, std::make_shared<const std::vector<int32_t>>());
    EXPECT_TRUE(empty_col->AllTrue());
    EXPECT_FALSE(empty_col->AllFalse());

    std::atomic<bool> start{false};
    std::vector<std::thread> threads;
    for (int t = 0; t < 8; ++t) {
        threads.emplace_back([&]() {
            while (!start.load(std::memory_order_acquire)) {
                std::this_thread::yield();
            }
            TargetBitmapView view(col->GetRawData(), col->size());
            TargetBitmapView vview(col->GetValidRawData(), col->size());
            EXPECT_EQ(col->size() - view.count(), 5u);
            EXPECT_TRUE(vview.all());
            EXPECT_FALSE(view[3]);
            EXPECT_FALSE(view[64]);
            EXPECT_FALSE(view[129]);
            EXPECT_TRUE(view[4]);
        });
    }
    start.store(true, std::memory_order_release);
    for (auto& th : threads) {
        th.join();
    }
    EXPECT_FALSE(col->HasSparseValidIds());
}

class SparseFilterPipelineTest : public ::testing::Test {
 protected:
    static constexpr int64_t kRows = 2000;
    static constexpr int64_t kDim = 16;
    static constexpr double kMaxRatio = 0.005;  // cap = 10 on 2000 rows
    static constexpr size_t kCap = 10;

    void
    SetUp() override {
        schema_ = std::make_shared<Schema>();
        vec_fid_ = schema_->AddDebugField(
            "vec", DataType::VECTOR_FLOAT, kDim, knowhere::metric::L2);
        pk_fid_ = schema_->AddDebugField("pk", DataType::INT64);
        raw_i64_fid_ = schema_->AddDebugField("raw_i64", DataType::INT64);
        null_i64_fid_ =
            schema_->AddDebugField("null_i64", DataType::INT64, true);
        sort_i64_fid_ = schema_->AddDebugField("sort_i64", DataType::INT64);
        bm_low_fid_ = schema_->AddDebugField("bm_low", DataType::INT64);
        bm_high_fid_ = schema_->AddDebugField("bm_high", DataType::INT64);
        inv_i64_fid_ = schema_->AddDebugField("inv_i64", DataType::INT64);
        raw_str_fid_ = schema_->AddDebugField("raw_str", DataType::VARCHAR);
        schema_->set_primary_field_id(pk_fid_);

        generated_ = std::make_unique<GeneratedData>(DataGen(schema_, kRows));

        raw_i64_.resize(kRows);
        null_i64_.resize(kRows);
        null_valid_.resize(kRows);
        sort_i64_.resize(kRows);
        bm_low_.resize(kRows);
        bm_high_.resize(kRows);
        inv_i64_.resize(kRows);
        raw_str_.resize(kRows);

        for (int64_t i = 0; i < kRows; ++i) {
            raw_i64_[i] = i;
            // Every odd row < 20 is NULL, with value 0 (must NOT match `< 10`!)
            null_valid_[i] = !(i < 20 && (i % 2 == 1));
            null_i64_[i] = null_valid_[i] ? i : 0;
            sort_i64_[i] = (i * 73) % kRows;
            bm_low_[i] = (i < 50) ? i : 100;  // cardinality 51 <= 500 (BITSET)
            bm_high_[i] = i;  // cardinality 2000 > 500 (ROARING)
            inv_i64_[i] = i;
            raw_str_[i] = "row_" + std::to_string(i);
        }

        for (auto& fd : *generated_->raw_->mutable_fields_data()) {
            const auto fid = fd.field_id();
            if (fid == pk_fid_.get() || fid == raw_i64_fid_.get()) {
                auto* dst =
                    fd.mutable_scalars()->mutable_long_data()->mutable_data();
                dst->Clear();
                for (auto v : raw_i64_) dst->Add(v);
            } else if (fid == null_i64_fid_.get()) {
                auto* dst =
                    fd.mutable_scalars()->mutable_long_data()->mutable_data();
                dst->Clear();
                auto* vdst = fd.mutable_valid_data();
                vdst->Clear();
                for (int64_t i = 0; i < kRows; ++i) {
                    dst->Add(null_i64_[i]);
                    vdst->Add(null_valid_[i] != 0);
                }
            } else if (fid == sort_i64_fid_.get()) {
                auto* dst =
                    fd.mutable_scalars()->mutable_long_data()->mutable_data();
                dst->Clear();
                for (auto v : sort_i64_) dst->Add(v);
            } else if (fid == bm_low_fid_.get()) {
                auto* dst =
                    fd.mutable_scalars()->mutable_long_data()->mutable_data();
                dst->Clear();
                for (auto v : bm_low_) dst->Add(v);
            } else if (fid == bm_high_fid_.get()) {
                auto* dst =
                    fd.mutable_scalars()->mutable_long_data()->mutable_data();
                dst->Clear();
                for (auto v : bm_high_) dst->Add(v);
            } else if (fid == inv_i64_fid_.get()) {
                auto* dst =
                    fd.mutable_scalars()->mutable_long_data()->mutable_data();
                dst->Clear();
                for (auto v : inv_i64_) dst->Add(v);
            } else if (fid == raw_str_fid_.get()) {
                auto* dst =
                    fd.mutable_scalars()->mutable_string_data()->mutable_data();
                dst->Clear();
                for (const auto& s : raw_str_) {
                    *dst->Add() = s;
                }
            }
        }

        auto seg = CreateSealedWithFieldDataLoaded(schema_, *generated_);
        segment_ = SegmentSealedSPtr(seg.release());

        {
            auto sort_idx = index::CreateScalarIndexSort<int64_t>();
            sort_idx->Build(kRows, sort_i64_.data());
            LoadIndexInfo info{};
            info.field_id = sort_i64_fid_.get();
            info.field_type = DataType::INT64;
            info.index_params = GenIndexParams(sort_idx.get());
            info.cache_index =
                CreateTestCacheIndex("sparse_ut_sort", std::move(sort_idx));
            segment_->LoadIndex(info);
        }
        {
            auto bm_low_idx = std::make_unique<index::BitmapIndex<int64_t>>();
            bm_low_idx->Build(kRows, bm_low_.data());
            LoadIndexInfo info{};
            info.field_id = bm_low_fid_.get();
            info.field_type = DataType::INT64;
            info.index_params = GenIndexParams(bm_low_idx.get());
            info.cache_index =
                CreateTestCacheIndex("sparse_ut_bm_low", std::move(bm_low_idx));
            segment_->LoadIndex(info);
        }
        {
            auto bm_high_idx = std::make_unique<index::BitmapIndex<int64_t>>();
            bm_high_idx->Build(kRows, bm_high_.data());
            LoadIndexInfo info{};
            info.field_id = bm_high_fid_.get();
            info.field_type = DataType::INT64;
            info.index_params = GenIndexParams(bm_high_idx.get());
            info.cache_index = CreateTestCacheIndex("sparse_ut_bm_high",
                                                    std::move(bm_high_idx));
            segment_->LoadIndex(info);
        }
        {
            auto inv_idx =
                std::make_unique<index::InvertedIndexTantivy<int64_t>>();
            Config cfg;
            inv_idx->BuildWithRawDataForUT(kRows, inv_i64_.data(), cfg);
            LoadIndexInfo info{};
            info.field_id = inv_i64_fid_.get();
            info.field_type = DataType::INT64;
            info.index_params = GenIndexParams(inv_idx.get());
            info.cache_index =
                CreateTestCacheIndex("sparse_ut_inv", std::move(inv_idx));
            segment_->LoadIndex(info);
        }
    }

    SearchResult
    RunVectorSearchOnSegment(const SegmentInternalInterface* seg,
                             int64_t active_count,
                             const float* query_vecs,
                             int64_t nq,
                             int64_t topk,
                             const expr::TypedExprPtr& pred,
                             Timestamp query_ts = MAX_TIMESTAMP,
                             Timestamp ttl = 0,
                             bool enable_expr_cache = false) {
        query::PlaceholderGroup ph_group;
        query::Placeholder ph;
        ph.tag_ = "$0";
        ph.num_of_queries_ = nq;
        ph.blob_.resize(nq * kDim * sizeof(float));
        std::copy_n(
            query_vecs, nq * kDim, reinterpret_cast<float*>(ph.blob_.data()));
        ph_group.emplace_back(std::move(ph));

        auto filter_node =
            std::make_shared<plan::FilterBitsNode>("filter_vs", pred);
        auto mvcc_node = std::make_shared<plan::MvccNode>(
            "mvcc_vs", std::vector<plan::PlanNodePtr>{filter_node});
        auto search_node = std::make_shared<plan::VectorSearchNode>(
            "vs_1", std::vector<plan::PlanNodePtr>{mvcc_node});
        auto plan = plan::PlanFragment(search_node);

        auto query_ctx = std::make_shared<QueryContext>(
            "test_sparse_vs",
            seg,
            active_count,
            query_ts,
            ttl,
            0,
            query::PlanOptions{false},
            std::make_shared<QueryConfig>(
                std::unordered_map<std::string, std::string>{}));
        query_ctx->set_enable_expr_cache(enable_expr_cache);
        if (seg->type() == SegmentType::Sealed) {
            query_ctx->set_read_snapshot(seg->CaptureReadSnapshot());
        }

        SearchInfo sinfo;
        sinfo.topk_ = topk;
        sinfo.metric_type_ = knowhere::metric::L2;
        sinfo.field_id_ = vec_fid_;
        sinfo.search_params_[knowhere::indexparam::EF] = 64;
        query_ctx->set_search_info(sinfo);
        query_ctx->set_placeholder_group(&ph_group);

        auto task = Task::Create("task_sparse_vs", plan, 0, query_ctx);
        while (auto out = task->Next()) {
            (void)out;
        }
        return query_ctx->get_search_result();
    }

    SchemaPtr schema_;
    FieldId vec_fid_;
    FieldId pk_fid_;
    FieldId raw_i64_fid_;
    FieldId null_i64_fid_;
    FieldId sort_i64_fid_;
    FieldId bm_low_fid_;
    FieldId bm_high_fid_;
    FieldId inv_i64_fid_;
    FieldId raw_str_fid_;

    std::unique_ptr<GeneratedData> generated_;
    std::vector<int64_t> raw_i64_;
    std::vector<int64_t> null_i64_;
    std::vector<uint8_t> null_valid_;
    std::vector<int64_t> sort_i64_;
    std::vector<int64_t> bm_low_;
    std::vector<int64_t> bm_high_;
    std::vector<int64_t> inv_i64_;
    std::vector<std::string> raw_str_;
    SegmentSealedSPtr segment_;
};

TEST_F(SparseFilterPipelineTest,
       AllProducersStaySparseAtCapFallbackAtCapPlusOneAndHandleEmptyAndNulls) {
    struct Case {
        const char* name;
        expr::TypedExprPtr empty_expr;     // V == 0
        expr::TypedExprPtr at_cap_expr;    // V == kCap (10)
        expr::TypedExprPtr over_cap_expr;  // V == kCap + 1 (11)
    };

    std::vector<int64_t> pk_in_cap = {
        900, 15, 3, 42, 7, 15, 101, 55, 88, 1200, 0};
    // 10 unique PKs after deduplicating 15!
    std::vector<int64_t> pk_in_over = pk_in_cap;
    pk_in_over.push_back(1999);

    std::vector<std::string> str_at_cap;
    std::vector<std::string> str_over_cap;
    for (size_t i = 0; i < kCap; ++i) {
        str_at_cap.push_back("row_" + std::to_string(i));
        str_over_cap.push_back("row_" + std::to_string(i));
    }
    str_over_cap.push_back("row_" + std::to_string(kCap));

    std::vector<Case> cases = {
        {"PkEqualAndLessThan",
         MakeInt64UnaryExpr(pk_fid_, proto::plan::OpType::Equal, -1),
         MakeInt64UnaryExpr(pk_fid_,
                            proto::plan::OpType::LessThan,
                            static_cast<int64_t>(kCap)),
         MakeInt64UnaryExpr(pk_fid_,
                            proto::plan::OpType::LessThan,
                            static_cast<int64_t>(kCap + 1))},
        {"PkInWithDuplicates",
         MakeInt64InExpr(pk_fid_, {-5, 99999}),
         MakeInt64InExpr(pk_fid_, pk_in_cap),
         MakeInt64InExpr(pk_fid_, pk_in_over)},
        {"PkBinaryRange",
         MakeInt64BinaryRangeExpr(pk_fid_, 50, true, 40, true),
         MakeInt64BinaryRangeExpr(pk_fid_, 100, true, 109, true),
         MakeInt64BinaryRangeExpr(pk_fid_, 100, true, 110, true)},
        {"RawNumeric",
         MakeInt64UnaryExpr(raw_i64_fid_, proto::plan::OpType::LessThan, 0),
         MakeInt64UnaryExpr(raw_i64_fid_,
                            proto::plan::OpType::LessThan,
                            static_cast<int64_t>(kCap)),
         MakeInt64UnaryExpr(raw_i64_fid_,
                            proto::plan::OpType::LessThan,
                            static_cast<int64_t>(kCap + 1))},
        {"NullableRawNumeric",
         MakeInt64UnaryExpr(null_i64_fid_, proto::plan::OpType::LessThan, 0),
         // In [0, 20), 10 odd rows are NULL and 10 even rows {0,2,..,18} match!
         MakeInt64UnaryExpr(null_i64_fid_, proto::plan::OpType::LessThan, 20),
         MakeInt64UnaryExpr(null_i64_fid_, proto::plan::OpType::LessThan, 21)},
        {"RawVarchar",
         MakeVarcharInExpr(raw_str_fid_, {"missing"}),
         MakeVarcharInExpr(raw_str_fid_, str_at_cap),
         MakeVarcharInExpr(raw_str_fid_, str_over_cap)},
        {"StlSortIndex",
         MakeInt64UnaryExpr(sort_i64_fid_, proto::plan::OpType::LessThan, 0),
         MakeInt64UnaryExpr(sort_i64_fid_,
                            proto::plan::OpType::LessThan,
                            static_cast<int64_t>(kCap)),
         MakeInt64UnaryExpr(sort_i64_fid_,
                            proto::plan::OpType::LessThan,
                            static_cast<int64_t>(kCap + 1))},
        {"StlSortIn",
         MakeInt64InExpr(sort_i64_fid_, {-9}),
         MakeInt64InExpr(sort_i64_fid_, pk_in_cap),
         MakeInt64InExpr(sort_i64_fid_, pk_in_over)},
        {"BitmapIndexBitsetMode",
         MakeInt64UnaryExpr(bm_low_fid_, proto::plan::OpType::LessThan, 0),
         MakeInt64UnaryExpr(bm_low_fid_,
                            proto::plan::OpType::LessThan,
                            static_cast<int64_t>(kCap)),
         MakeInt64UnaryExpr(bm_low_fid_,
                            proto::plan::OpType::LessThan,
                            static_cast<int64_t>(kCap + 1))},
        {"BitmapIndexBitsetIn",
         MakeInt64InExpr(bm_low_fid_, {-1}),
         MakeInt64InExpr(bm_low_fid_, {9, 7, 5, 3, 1, 8, 6, 4, 2, 0}),
         MakeInt64InExpr(bm_low_fid_, {10, 9, 7, 5, 3, 1, 8, 6, 4, 2, 0})},
        {"BitmapIndexRoaringMode",
         MakeInt64UnaryExpr(bm_high_fid_, proto::plan::OpType::LessThan, 0),
         MakeInt64UnaryExpr(bm_high_fid_,
                            proto::plan::OpType::LessThan,
                            static_cast<int64_t>(kCap)),
         MakeInt64UnaryExpr(bm_high_fid_,
                            proto::plan::OpType::LessThan,
                            static_cast<int64_t>(kCap + 1))},
        {"InvertedIndexTantivy",
         MakeInt64UnaryExpr(inv_i64_fid_, proto::plan::OpType::LessThan, 0),
         MakeInt64UnaryExpr(inv_i64_fid_,
                            proto::plan::OpType::LessThan,
                            static_cast<int64_t>(kCap)),
         MakeInt64UnaryExpr(inv_i64_fid_,
                            proto::plan::OpType::LessThan,
                            static_cast<int64_t>(kCap + 1))},
        {"InvertedIndexIn",
         MakeInt64InExpr(inv_i64_fid_, {-1}),
         MakeInt64InExpr(inv_i64_fid_, pk_in_cap),
         MakeInt64InExpr(inv_i64_fid_, pk_in_over)},
    };

    for (const auto& tc : cases) {
        SCOPED_TRACE(tc.name);

        ColumnVectorPtr base_empty, base_cap, base_over;
        {
            ScopedFilterMapConfig off({false, 1000, kMaxRatio});
            base_empty = RunFilterAndMvcc(segment_.get(), kRows, tc.empty_expr);
            base_cap = RunFilterAndMvcc(segment_.get(), kRows, tc.at_cap_expr);
            base_over =
                RunFilterAndMvcc(segment_.get(), kRows, tc.over_cap_expr);
            EXPECT_FALSE(base_cap->HasSparseValidIds());
        }
        {
            // Below minRows -> stays Dense
            ScopedFilterMapConfig high_min({true, kRows + 1, kMaxRatio});
            auto dense_due_to_min =
                RunFilterAndMvcc(segment_.get(), kRows, tc.at_cap_expr);
            EXPECT_FALSE(dense_due_to_min->HasSparseValidIds());
            ExpectFilteredColumnsEqual(dense_due_to_min, base_cap);
        }
        {
            ScopedFilterMapConfig on({true, 1000, kMaxRatio});
            auto sp_empty =
                RunFilterAndMvcc(segment_.get(), kRows, tc.empty_expr);
            ASSERT_NE(sp_empty, nullptr);
            EXPECT_TRUE(sp_empty->HasSparseValidIds());
            EXPECT_TRUE(sp_empty->GetSparseValidIds()->empty());
            ExpectFilteredColumnsEqual(sp_empty, base_empty);

            auto sp_cap =
                RunFilterAndMvcc(segment_.get(), kRows, tc.at_cap_expr);
            ASSERT_NE(sp_cap, nullptr);
            EXPECT_TRUE(sp_cap->HasSparseValidIds()) << tc.name;
            EXPECT_EQ(sp_cap->GetSparseValidIds()->size(), kCap);
            ExpectFilteredColumnsEqual(sp_cap, base_cap);

            auto dense_over =
                RunFilterAndMvcc(segment_.get(), kRows, tc.over_cap_expr);
            ASSERT_NE(dense_over, nullptr);
            EXPECT_FALSE(dense_over->HasSparseValidIds()) << tc.name;
            ExpectFilteredColumnsEqual(dense_over, base_over);
        }
    }

    // Multi-batch promotion test (batch_size = 128 across 2000 rows -> 16 batches):
    // matches in rows [500, 511) stay sparse through batches 0..3 and promote
    // mid-stream in batch 3/4 cleanly!
    const int64_t prev_batch = EXEC_EVAL_EXPR_BATCH_SIZE.load();
    SetDefaultExecEvalExprBatchSize(128);
    auto mid_batch_over = MakeInt64BinaryRangeExpr(
        raw_i64_fid_, 500, true, 510, true);  // 11 > 10
    auto mid_batch_cap = MakeInt64BinaryRangeExpr(
        raw_i64_fid_, 500, true, 509, true);  // 10 == 10
    ColumnVectorPtr base_mid_over, base_mid_cap;
    {
        ScopedFilterMapConfig off({false, 1000, kMaxRatio});
        base_mid_over = RunFilterAndMvcc(segment_.get(), kRows, mid_batch_over);
        base_mid_cap = RunFilterAndMvcc(segment_.get(), kRows, mid_batch_cap);
    }
    {
        ScopedFilterMapConfig on({true, 1000, kMaxRatio});
        auto sp_mid = RunFilterAndMvcc(segment_.get(), kRows, mid_batch_cap);
        EXPECT_TRUE(sp_mid->HasSparseValidIds());
        ExpectFilteredColumnsEqual(sp_mid, base_mid_cap);

        auto dense_mid =
            RunFilterAndMvcc(segment_.get(), kRows, mid_batch_over);
        EXPECT_FALSE(dense_mid->HasSparseValidIds());
        ExpectFilteredColumnsEqual(dense_mid, base_mid_over);
    }
    SetDefaultExecEvalExprBatchSize(prev_batch);
}

TEST_F(
    SparseFilterPipelineTest,
    CompoundPredicatesStayDenseAndMvccHandlesDeletesAndTimestampsOnSealedAndGrowing) {
    // 1. Compound AND / OR / NOT stay Dense upfront
    auto lhs =
        MakeInt64UnaryExpr(sort_i64_fid_, proto::plan::OpType::LessThan, 5);
    auto rhs =
        MakeInt64UnaryExpr(raw_i64_fid_, proto::plan::OpType::LessThan, 5);
    std::vector<expr::TypedExprPtr> compounds = {
        std::make_shared<expr::LogicalBinaryExpr>(
            expr::LogicalBinaryExpr::OpType::And, lhs, rhs),
        std::make_shared<expr::LogicalBinaryExpr>(
            expr::LogicalBinaryExpr::OpType::Or, lhs, rhs),
        std::make_shared<expr::LogicalUnaryExpr>(
            expr::LogicalUnaryExpr::OpType::LogicalNot,
            MakeInt64UnaryExpr(
                raw_i64_fid_, proto::plan::OpType::LessThan, kRows - 3)),
    };
    for (const auto& compound : compounds) {
        ColumnVectorPtr base;
        {
            ScopedFilterMapConfig off({false, 1000, kMaxRatio});
            base = RunFilterAndMvcc(segment_.get(), kRows, compound);
        }
        {
            ScopedFilterMapConfig on({true, 1000, kMaxRatio});
            auto actual = RunFilterAndMvcc(segment_.get(), kRows, compound);
            EXPECT_FALSE(actual->HasSparseValidIds());
            ExpectFilteredColumnsEqual(actual, base);
        }
    }

    // 2. Sealed MVCC delete filtering at multiple query timestamps without densifying
    std::vector<idx_t> deleted_pks = {0, 2, 4};
    auto ids = std::make_unique<IdArray>();
    ids->mutable_int_id()->mutable_data()->Add(deleted_pks.begin(),
                                               deleted_pks.end());
    std::vector<Timestamp> del_ts = {100, 200, 300};
    LoadDeletedRecordInfo del_info{
        del_ts.data(), ids.get(), static_cast<int64_t>(deleted_pks.size())};
    segment_->LoadDeletedRecord(del_info);

    auto pred = MakeInt64UnaryExpr(pk_fid_, proto::plan::OpType::LessThan, 6);
    for (Timestamp qts : {Timestamp(50), Timestamp(150), MAX_TIMESTAMP}) {
        SCOPED_TRACE(qts);
        ColumnVectorPtr base;
        {
            ScopedFilterMapConfig off({false, 1000, kMaxRatio});
            base = RunFilterAndMvcc(segment_.get(), kRows, pred, qts);
        }
        {
            ScopedFilterMapConfig on({true, 1000, kMaxRatio});
            auto sp = RunFilterAndMvcc(segment_.get(), kRows, pred, qts);
            EXPECT_TRUE(sp->HasSparseValidIds());
            ExpectFilteredColumnsEqual(sp, base);
        }
    }

    // 3. Growing segment: PK + RawData + TTL + Delete + VectorSearch equivalence
    auto growing = CreateGrowingSegment(schema_, empty_index_meta);
    std::vector<Timestamp> grow_ts(kRows);
    for (int64_t i = 0; i < kRows; ++i) {
        grow_ts[i] = static_cast<Timestamp>(1000 + i);
    }
    auto pre_off = growing->PreInsert(kRows);
    growing->Insert(pre_off,
                    kRows,
                    generated_->row_ids_.data(),
                    grow_ts.data(),
                    generated_->raw_);
    std::vector<idx_t> grow_del_pks = {1, 5};
    IdArray grow_del_ids;
    grow_del_ids.mutable_int_id()->mutable_data()->Add(grow_del_pks.begin(),
                                                       grow_del_pks.end());
    std::vector<Timestamp> grow_del_ts = {5000, 5000};
    ASSERT_TRUE(growing->Delete(2, &grow_del_ids, grow_del_ts.data()).ok());

    const auto vec_col = generated_->get_col<float>(vec_fid_);
    auto grow_pk_pred =
        MakeInt64UnaryExpr(pk_fid_, proto::plan::OpType::LessThan, 8);
    auto grow_raw_pred =
        MakeInt64UnaryExpr(raw_i64_fid_, proto::plan::OpType::LessThan, 8);
    for (const auto& gpred : {grow_pk_pred, grow_raw_pred}) {
        ColumnVectorPtr gbase;
        SearchResult gbase_vs;
        {
            ScopedFilterMapConfig off({false, 1000, kMaxRatio});
            gbase = RunFilterAndMvcc(
                growing.get(), kRows, gpred, 6000, /*collection_ttl=*/1002);
            gbase_vs = RunVectorSearchOnSegment(
                growing.get(), kRows, vec_col.data(), 2, 5, gpred, 6000, 1002);
        }
        {
            ScopedFilterMapConfig on({true, 1000, kMaxRatio});
            auto gsp = RunFilterAndMvcc(
                growing.get(), kRows, gpred, 6000, /*collection_ttl=*/1002);
            EXPECT_TRUE(gsp->HasSparseValidIds());
            // Rows < 8: TTL=1002 drops {0,1,2} (ts <= 1002), Delete drops {1,5}
            // -> surviving {3, 4, 6, 7}
            EXPECT_EQ(*gsp->GetSparseValidIds(),
                      (std::vector<int32_t>{3, 4, 6, 7}));
            ExpectFilteredColumnsEqual(gsp, gbase);

            auto gsp_vs = RunVectorSearchOnSegment(
                growing.get(), kRows, vec_col.data(), 2, 5, gpred, 6000, 1002);
            EXPECT_EQ(gsp_vs.seg_offsets_, gbase_vs.seg_offsets_);
        }
    }
}

TEST_F(SparseFilterPipelineTest,
       VectorSearchAndExprResCachePreserveSparseBruteForceAcrossModes) {
    const auto vec_col = generated_->get_col<float>(vec_fid_);
    auto vec_indexing = GenVecIndexing(
        kRows, kDim, vec_col.data(), knowhere::IndexEnum::INDEX_HNSW);
    LoadIndexInfo vec_load{};
    vec_load.field_id = vec_fid_.get();
    vec_load.field_type = DataType::VECTOR_FLOAT;
    vec_load.index_params = {
        {"index_type", knowhere::IndexEnum::INDEX_HNSW},
        {"metric_type", knowhere::metric::L2},
    };
    vec_load.cache_index =
        CreateTestCacheIndex("sparse_ut_vec_hnsw", std::move(vec_indexing));
    segment_->LoadIndex(vec_load);

    // Verify HNSW vector search equivalence at V = 0, V = 7 (<= cap, forced BF),
    // and V = 25 (> cap, Dense HNSW).
    for (int64_t thr : {int64_t(0), int64_t(7), int64_t(25)}) {
        SCOPED_TRACE(thr);
        auto pred = MakeInt64UnaryExpr(
            sort_i64_fid_, proto::plan::OpType::LessThan, thr);
        SearchResult dense_res, sparse_res;
        {
            ScopedFilterMapConfig off({false, 1000, kMaxRatio});
            dense_res = RunVectorSearchOnSegment(
                segment_.get(), kRows, vec_col.data(), 3, 5, pred);
        }
        {
            ScopedFilterMapConfig on({true, 1000, kMaxRatio});
            sparse_res = RunVectorSearchOnSegment(
                segment_.get(), kRows, vec_col.data(), 3, 5, pred);
        }
        ASSERT_EQ(sparse_res.seg_offsets_.size(),
                  dense_res.seg_offsets_.size());
        for (size_t i = 0; i < dense_res.seg_offsets_.size(); ++i) {
            EXPECT_EQ(sparse_res.seg_offsets_[i], dense_res.seg_offsets_[i]);
            if (dense_res.seg_offsets_[i] >= 0) {
                EXPECT_NEAR(
                    sparse_res.distances_[i], dense_res.distances_[i], 1e-4f);
            }
        }
    }

    // Verify ExprResCache in both Memory and Disk modes:
    // - Miss #1 (threshold=2): not admitted, 0 entries, 0 materialization bytes
    // - Miss #2 (threshold=2): admitted as compact sparse IDs (< 256 bytes)
    // - Hit #3: returns HasSparseValidIds() == true without N-bit allocation
    // - Clear() / RetireGeneration(): evicts entry and refunds budget to 0
    auto pred = MakeInt64UnaryExpr(
        bm_low_fid_, proto::plan::OpType::LessThan, 6);  // 6 rows <= cap
    ColumnVectorPtr baseline;
    SearchResult dense_vs;
    {
        ScopedFilterMapConfig off({false, 1000, kMaxRatio});
        baseline = RunFilterAndMvcc(segment_.get(), kRows, pred);
        dense_vs = RunVectorSearchOnSegment(
            segment_.get(), kRows, vec_col.data(), 2, 5, pred);
    }

    const auto tmp_cache_dir =
        std::filesystem::temp_directory_path() / "milvus_sparse_cache_ut";
    for (CacheMode mode : {CacheMode::Memory, CacheMode::Disk}) {
        SCOPED_TRACE(mode == CacheMode::Memory ? "Memory" : "Disk");
        CacheConfig ccfg;
        ccfg.mode = mode;
        ccfg.admission_threshold = 2;
        ccfg.mem_min_eval_duration_us = 0;
        ccfg.disk_min_eval_duration_us = 0;
        ccfg.disk_base_path = tmp_cache_dir.string();

        ScopedExprResCache cache_guard(ccfg);
        auto snapshot = segment_->CaptureReadSnapshot();
        ASSERT_NE(snapshot, nullptr);
        ASSERT_FALSE(snapshot->GetExprCacheGeneration()->IsRetired());

        ScopedFilterMapConfig on({true, 1000, kMaxRatio});
        auto& mgr = ExprResCacheManager::Instance();

        // Miss #1: below admission_threshold (2) -> not admitted
        auto out1 = RunFilterAndMvcc(segment_.get(),
                                     kRows,
                                     pred,
                                     MAX_TIMESTAMP,
                                     0,
                                     /*enable_expr_cache=*/true,
                                     snapshot);
        EXPECT_TRUE(out1->HasSparseValidIds());
        EXPECT_EQ(mgr.GetEntryCount(), 0u);
        EXPECT_EQ(mgr.GetMaterializationBytes(), 0u);

        // Miss #2: reaches threshold -> admitted as compact sparse entry
        auto out2 = RunFilterAndMvcc(segment_.get(),
                                     kRows,
                                     pred,
                                     MAX_TIMESTAMP,
                                     0,
                                     /*enable_expr_cache=*/true,
                                     snapshot);
        EXPECT_TRUE(out2->HasSparseValidIds());
        EXPECT_EQ(mgr.GetEntryCount(), 1u);
        EXPECT_GT(mgr.GetCurrentBytes(), 0u);
        EXPECT_LT(mgr.GetCurrentBytes(), 256u);

        // Hit #3: served from sparse cache, preserving HasSparseValidIds()!
        auto out3 = RunFilterAndMvcc(segment_.get(),
                                     kRows,
                                     pred,
                                     MAX_TIMESTAMP,
                                     0,
                                     /*enable_expr_cache=*/true,
                                     snapshot);
        EXPECT_TRUE(out3->HasSparseValidIds());
        EXPECT_EQ(mgr.GetMaterializationBytes(), 0u);
        ExpectFilteredColumnsEqual(out3, baseline);

        // VectorSearch hitting cached sparse IDs matches Dense baseline
        auto cached_vs = RunVectorSearchOnSegment(segment_.get(),
                                                  kRows,
                                                  vec_col.data(),
                                                  2,
                                                  5,
                                                  pred,
                                                  MAX_TIMESTAMP,
                                                  0,
                                                  /*enable_expr_cache=*/true);
        EXPECT_EQ(cached_vs.seg_offsets_, dense_vs.seg_offsets_);

        // Evict and verify budget refund via Clear() (Memory) and
        // RetireGeneration() (Disk).
        if (mode == CacheMode::Memory) {
            mgr.Clear();
        } else {
            auto retired = mgr.RetireGeneration(
                segment_->get_segment_id(), snapshot->GetExprCacheGeneration());
            (void)retired;
        }
        EXPECT_EQ(mgr.GetEntryCount(), 0u);
        EXPECT_EQ(mgr.GetCurrentBytes(), 0u);
    }
    std::error_code ec;
    std::filesystem::remove_all(tmp_cache_dir, ec);
}

}  // namespace
}  // namespace milvus::exec
