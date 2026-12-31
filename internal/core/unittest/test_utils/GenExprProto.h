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

#pragma once

#include <cstdint>
#include <memory>
#include <string>
#include <type_traits>

#include "common/Types.h"
#include "pb/plan.pb.h"

namespace milvus {
class BaseVector;
using VectorPtr = std::shared_ptr<BaseVector>;
class ColumnVector;
using ColumnVectorPtr = std::shared_ptr<ColumnVector>;
namespace exec {
class ExplainRecorder;
}  // namespace exec
namespace expr {
class ITypeExpr;
}  // namespace expr
namespace plan {
class PlanNode;
}  // namespace plan
namespace query {
struct PlanOptions;
}  // namespace query
namespace segcore {
class SegmentInternalInterface;
}  // namespace segcore
}  // namespace milvus

namespace milvus::test {

template <typename T>
inline constexpr bool always_false = false;

ColumnVectorPtr
GetColumnVectorForTest(const VectorPtr& result);

proto::plan::ColumnInfo*
GenColumnInfo(
    int64_t field_id,
    proto::schema::DataType field_type,
    bool auto_id,
    bool is_pk,
    proto::schema::DataType element_type = proto::schema::DataType::None,
    bool nullable = false);

template <typename T>
auto
GenGenericValue(T value) {
    auto generic = new proto::plan::GenericValue();
    if constexpr (std::is_same_v<T, bool>) {
        generic->set_bool_val(static_cast<bool>(value));
    } else if constexpr (std::is_integral_v<T>) {
        generic->set_int64_val(static_cast<int64_t>(value));
    } else if constexpr (std::is_floating_point_v<T>) {
        generic->set_float_val(static_cast<float>(value));
    } else if constexpr (std::is_same_v<T, std::string>) {
        generic->set_string_val(static_cast<std::string>(value));
    } else if constexpr (std::is_same_v<T, const char*> ||
                         std::is_same_v<std::decay_t<T>, const char*> ||
                         (std::is_array_v<T> &&
                          std::is_same_v<std::remove_extent_t<T>,
                                         const char>)) {
        generic->set_string_val(std::string(value));
    } else {
        static_assert(always_false<T>);
    }
    return generic;
}

template <typename T>
auto
GenUnaryRangeExpr(proto::plan::OpType op, T& value) {
    auto unary_range_expr = new proto::plan::UnaryRangeExpr();
    unary_range_expr->set_op(op);
    auto generic = GenGenericValue(value);
    unary_range_expr->set_allocated_value(generic);
    return unary_range_expr;
}

proto::plan::NullExpr*
GenNullExpr(NullExprType op);

std::unique_ptr<proto::plan::Expr>
GenExpr();

std::shared_ptr<milvus::plan::PlanNode>
CreateRetrievePlanByExpr(std::shared_ptr<milvus::expr::ITypeExpr> expr);

std::shared_ptr<milvus::plan::PlanNode>
CreateRetrievePlanForRandomSample(
    float sample_factor,
    std::shared_ptr<milvus::expr::ITypeExpr> expr = nullptr);

std::shared_ptr<milvus::plan::PlanNode>
CreateSearchPlanByExpr(std::shared_ptr<milvus::expr::ITypeExpr> expr);

ColumnVectorPtr
gen_filter_res(milvus::plan::PlanNode* plan_node,
               const milvus::segcore::SegmentInternalInterface* segment,
               uint64_t active_count,
               uint64_t timestamp,
               FixedVector<int32_t>* offsets = nullptr,
               int32_t consistency_level = 0);

ColumnVectorPtr
gen_filter_res(milvus::plan::PlanNode* plan_node,
               const milvus::segcore::SegmentInternalInterface* segment,
               uint64_t active_count,
               uint64_t timestamp,
               FixedVector<int32_t>* offsets,
               std::shared_ptr<milvus::exec::ExplainRecorder> explain);

ColumnVectorPtr
gen_filter_res(milvus::plan::PlanNode* plan_node,
               const milvus::segcore::SegmentInternalInterface* segment,
               uint64_t active_count,
               uint64_t timestamp,
               FixedVector<int32_t>* offsets,
               std::shared_ptr<milvus::exec::ExplainRecorder> explain,
               const milvus::query::PlanOptions& plan_options);

}  // namespace milvus::test
