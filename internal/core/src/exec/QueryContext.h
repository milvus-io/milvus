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

#pragma once

#include <memory>
#include <string>
#include <vector>

#include <folly/Executor.h>
#include <folly/executors/CPUThreadPoolExecutor.h>
#include <folly/Optional.h>
#include <folly/CancellationToken.h>

#include "common/Common.h"
#include "common/Types.h"
#include "common/Exception.h"
#include "common/StructElementOffsets.h"
#include "common/OpContext.h"
#include "exec/ExplainRecorder.h"
#include "segcore/SegmentInterface.h"
#include "segcore/Utils.h"

namespace milvus::exec {

enum class ContextScope { GLOBAL = 0, SESSION = 1, QUERY = 2, Executor = 3 };

class BaseConfig {
 public:
    virtual folly::Optional<std::string>
    Get(const std::string& key) const = 0;

    template <typename T>
    folly::Optional<T>
    Get(const std::string& key) const {
        auto val = Get(key);
        if (val.hasValue()) {
            return folly::to<T>(val.value());
        } else {
            return folly::none;
        }
    }

    template <typename T>
    T
    Get(const std::string& key, const T& default_value) const {
        auto val = Get(key);
        if (val.hasValue()) {
            return folly::to<T>(val.value());
        } else {
            return default_value;
        }
    }

    virtual ~BaseConfig() = default;
};

class MemConfig : public BaseConfig {
 public:
    explicit MemConfig(
        const std::unordered_map<std::string, std::string>& values)
        : values_(values) {
    }

    explicit MemConfig() : values_{} {
    }

    explicit MemConfig(std::unordered_map<std::string, std::string>&& values)
        : values_(std::move(values)) {
    }

    folly::Optional<std::string>
    Get(const std::string& key) const override {
        folly::Optional<std::string> val;
        auto it = values_.find(key);
        if (it != values_.end()) {
            val = it->second;
        }
        return val;
    }

 private:
    std::unordered_map<std::string, std::string> values_;
};

class QueryConfig : public MemConfig {
 public:
    static constexpr const char* kExprEvalBatchSize =
        "expression.eval_batch_size";

    explicit QueryConfig(
        const std::unordered_map<std::string, std::string>& values = {})
        : MemConfig(values),
          expr_eval_batch_size_(BaseConfig::Get<int64_t>(
              kExprEvalBatchSize, EXEC_EVAL_EXPR_BATCH_SIZE.load())) {
    }

    int64_t
    get_expr_batch_size() const {
        return expr_eval_batch_size_;
    }

 private:
    // Operators and expression leaves must share one parent-row batch size.
    const int64_t expr_eval_batch_size_;
};

class Context {
 public:
    explicit Context(ContextScope scope,
                     const std::shared_ptr<const Context> parent = nullptr)
        : scope_(scope), parent_(parent) {
    }

    ContextScope
    scope() const {
        return scope_;
    }

    std::shared_ptr<const Context>
    parent() const {
        return parent_;
    }
    // // TODO: support dynamic update
    // void
    // set_config(const std::shared_ptr<const Config>& config) {
    //     std::atomic_exchange(&config_, config);
    // }

    // std::shared_ptr<const config>
    // get_config() {
    //     return config_;
    // }

 private:
    ContextScope scope_;
    std::shared_ptr<const Context> parent_;
    //std::shared_ptr<const Config> config_;
};

class QueryContext : public Context {
 public:
    QueryContext(const std::string& query_id,
                 const milvus::segcore::SegmentInternalInterface* segment,
                 int64_t active_count,
                 milvus::Timestamp timestamp,
                 milvus::Timestamp collection_ttl = 0,
                 int32_t consistency_level = 0,
                 const query::PlanOptions& plan_options = query::PlanOptions(),
                 std::shared_ptr<QueryConfig> query_config =
                     std::make_shared<QueryConfig>(),
                 folly::Executor* executor = nullptr,
                 std::unordered_map<std::string, std::shared_ptr<BaseConfig>>
                     connector_configs = {},
                 int64_t entity_ttl_physical_time_us = 0)
        : Context(ContextScope::QUERY),
          query_id_(query_id),
          segment_(segment),
          active_count_(active_count),
          query_timestamp_(timestamp),
          entity_ttl_physical_time_us_(
              entity_ttl_physical_time_us > 0
                  ? entity_ttl_physical_time_us
                  : static_cast<int64_t>(
                        milvus::segcore::TimestampToPhysicalMs(timestamp)) *
                        1000),
          collection_ttl_timestamp_(collection_ttl),
          query_config_(query_config),
          executor_(executor),
          consistency_level_(consistency_level),
          plan_options_(plan_options) {
    }

    folly::Executor*
    executor() const {
        return executor_;
    }

    const std::shared_ptr<milvus::exec::ExplainRecorder>&
    get_explain() const {
        return explain_;
    }

    void
    set_explain(std::shared_ptr<milvus::exec::ExplainRecorder> explain) {
        explain_ = std::move(explain);
        if (explain_ != nullptr && segment_ != nullptr) {
            const bool is_growing = segment_->type() == SegmentType::Growing;
            explain_->SetGrowing(is_growing);
            for (const auto& hint : plan_options_.index_hints) {
                if (is_growing) {
                    explain_->RegisterHint(
                        hint.index_id, FieldId(hint.field_id), false);
                    continue;
                }
                const auto regs =
                    segment_->IndexRegistrations(FieldId(hint.field_id));
                const auto target =
                    segcore::IndexIdentity::PreBuiltIndex(hint.index_id);
                const auto it = std::find_if(
                    regs.begin(), regs.end(), [&](const auto& reg) {
                        return reg.key.identity == target;
                    });
                if (it == regs.end()) {
                    explain_->RegisterHint(
                        hint.index_id, FieldId(hint.field_id), false);
                } else {
                    const bool is_json = it->json_cast_type.data_type() !=
                                         JsonCastType::DataType::UNKNOWN;
                    explain_->RegisterHint(hint.index_id,
                                           FieldId(hint.field_id),
                                           true,
                                           is_json,
                                           it->json_path);
                }
            }
        }
    }

    std::shared_ptr<QueryConfig>
    query_config() const {
        return query_config_;
    }

    std::string
    query_id() const {
        return query_id_;
    }

    const milvus::segcore::SegmentInternalInterface*
    get_segment() {
        return segment_;
    }

    milvus::Timestamp
    get_query_timestamp() {
        return query_timestamp_;
    }

    int64_t
    get_entity_ttl_physical_time_us() {
        return entity_ttl_physical_time_us_;
    }

    milvus::Timestamp
    get_collection_ttl() {
        return collection_ttl_timestamp_;
    }

    int64_t
    get_active_count() {
        return active_count_;
    }

    milvus::SearchInfo
    get_search_info() {
        return search_info_;
    }

    knowhere::MetricType
    get_metric_type() {
        return search_info_.metric_type_;
    }

    const query::PlaceholderGroup*
    get_placeholder_group() {
        return placeholder_group_;
    }

    void
    set_search_info(const milvus::SearchInfo& search_info,
                    const tracer::TraceContext* trace_ctx = nullptr) {
        search_info_ = search_info;
        if (trace_ctx != nullptr) {
            search_info_.trace_ctx_ = *trace_ctx;
        }
    }

    void
    set_placeholder_group(const query::PlaceholderGroup* placeholder_group) {
        placeholder_group_ = placeholder_group;
    }

    void
    set_search_result(milvus::SearchResult&& result) {
        search_result_ = std::move(result);
    }

    milvus::SearchResult&&
    get_search_result() {
        return std::move(search_result_);
    }

    void
    set_op_context(milvus::OpContext* op_context) {
        op_context_ = op_context;
    }

    milvus::OpContext*
    get_op_context() {
        return op_context_;
    }

    int32_t
    get_consistency_level() {
        return consistency_level_;
    }

    const query::PlanOptions&
    get_plan_options() const {
        return plan_options_;
    }

    void
    set_struct_name(const std::string& field_name) {
        struct_name_ = field_name;
    }

    const std::string&
    get_struct_name() const {
        return struct_name_;
    }

    void
    set_struct_element_offsets(
        std::shared_ptr<const IStructElementOffsets> offsets) {
        struct_element_offsets_ = std::move(offsets);
    }

    std::shared_ptr<const IStructElementOffsets>
    get_struct_element_offsets() const {
        return struct_element_offsets_;
    }

    std::shared_ptr<const IStructElementOffsets>
    get_struct_element_offsets(FieldId field_id) const {
        return read_snapshot_
                   ? read_snapshot_->GetStructElementOffsets(field_id)
                   : segment_->GetStructElementOffsets(field_id);
    }

    SchemaPtr
    get_schema_snapshot() const {
        if (segment_->type() == SegmentType::Sealed) {
            return get_read_schema();
        }
        return segment_->get_schema_snapshot();
    }

    void
    set_active_element_count(int64_t count) {
        active_element_count_ = count;
    }

    int64_t
    get_active_element_count() const {
        return active_element_count_;
    }

    void
    set_bitset_is_element_level(bool is_element_level) {
        bitset_is_element_level_ = is_element_level;
    }

    bool
    bitset_is_element_level() const {
        return bitset_is_element_level_;
    }

    // Set by MvccNode when no filtering is needed (sealed, no filter,
    // no deletes, no TTL). VectorSearchNode checks this to pass empty
    // BitsetView to Knowhere (IDSelectorAll fast path).
    void
    set_all_rows_visible(bool v) {
        all_rows_visible_ = v;
    }

    bool
    get_all_rows_visible() const {
        return all_rows_visible_;
    }

    void
    set_enable_expr_cache(bool enable) {
        enable_expr_cache_ = enable;
    }

    bool
    get_enable_expr_cache() const {
        return enable_expr_cache_;
    }

    void
    set_enable_sub_expr_cache_write(bool enable) {
        enable_sub_expr_cache_write_ = enable;
    }

    bool
    get_enable_sub_expr_cache_write() const {
        return enable_sub_expr_cache_write_;
    }

    // Logical read semantics belong to the plan's schema, independently of
    // the schema used to encode/load the shared physical segment.
    void
    set_read_schema(SchemaPtr schema) {
        read_schema_ = std::move(schema);
    }

    SchemaPtr
    get_read_schema() const {
        AssertInfo(read_schema_ || !segment_->RequiresExplicitReadSchema(),
                   "sealed View query requires an explicit read schema");
        return read_schema_ ? read_schema_ : segment_->get_schema_snapshot();
    }

    void
    set_read_snapshot(std::shared_ptr<const segcore::SegmentReadSnapshot> s) {
        read_snapshot_ = std::move(s);
    }

    std::shared_ptr<const segcore::SegmentReadSnapshot>
    get_read_snapshot() const {
        return read_snapshot_;
    }

 private:
    folly::Executor* executor_;
    //folly::Executor::KeepAlive<> executor_keepalive_;
    std::shared_ptr<QueryConfig> query_config_;
    std::string query_id_;

    // current segment that query execute in
    const milvus::segcore::SegmentInternalInterface* segment_;
    // num rows for current query
    int64_t active_count_;
    // timestamp this query generate (for MVCC consistency)
    milvus::Timestamp query_timestamp_;
    // physical time in microseconds (for entity-level TTL filtering)
    // This is already converted from TSO timestamp to physical time in Go layer
    int64_t entity_ttl_physical_time_us_;
    std::shared_ptr<milvus::exec::ExplainRecorder> explain_{nullptr};
    milvus::Timestamp collection_ttl_timestamp_;
    // used for vector search
    milvus::SearchInfo search_info_;
    const query::PlaceholderGroup* placeholder_group_{nullptr};

    // used for store segment search result
    milvus::SearchResult search_result_;

    // used for save op context
    milvus::OpContext* op_context_{nullptr};

    int32_t consistency_level_ = 0;

    query::PlanOptions plan_options_;

    std::string struct_name_;
    std::shared_ptr<const IStructElementOffsets> struct_element_offsets_{
        nullptr};
    int64_t active_element_count_{0};  // Total elements in active documents
    // Whether the current bitset has been converted to element-level.
    // Set by element-level filter/search operators after row-to-element
    // conversion.
    bool bitset_is_element_level_{false};

    // Request-scoped sealed read snapshot, captured exactly once in
    // ExecPlanNodeVisitor::visit() while the request read lease is held.
    // Expressions borrow the raw pointer at construction; the shared_ptr here
    // is the single owner for the whole ExecuteTask.
    std::shared_ptr<const segcore::SegmentReadSnapshot> read_snapshot_{nullptr};
    SchemaPtr read_schema_;

    // MVCC fast path: set true when sealed + no-filter + no-delete + no-TTL
    bool all_rows_visible_{false};

    // Expression filter cache for two-stage search
    bool enable_expr_cache_ = false;
    // Allow sub-expression results (for example TextMatch/PhraseMatch) to be
    // inserted into ExprResCacheManager. Two-stage search disables this to
    // avoid duplicating the cached full-filter bitmap with cached child
    // bitmaps in the same request path.
    bool enable_sub_expr_cache_write_ = true;
};

// Represent the state of one thread of query execution.
// TODO: add more class member such as memory pool
class ExecContext : public Context {
 public:
    explicit ExecContext(QueryContext* query_context)
        : Context(ContextScope::Executor),
          query_context_(query_context),
          explain_(query_context != nullptr ? query_context->get_explain()
                                            : nullptr) {
    }

    QueryContext*
    get_query_context() const {
        return query_context_;
    }

    std::shared_ptr<QueryConfig>
    get_query_config() const {
        return query_context_->query_config();
    }

    const std::shared_ptr<milvus::exec::ExplainRecorder>&
    get_explain() const {
        return explain_;
    }

    void
    set_explain(std::shared_ptr<milvus::exec::ExplainRecorder> explain) {
        explain_ = std::move(explain);
    }

    void
    set_op_step(int32_t step) {
        op_step_ = step;
    }

    int32_t
    get_op_step() const {
        return op_step_;
    }

 private:
    QueryContext* query_context_;
    std::shared_ptr<milvus::exec::ExplainRecorder> explain_{nullptr};
    int32_t op_step_{-1};
};

/// @brief Helper function to check cancellation token and throw if cancelled.
/// This function safely checks the cancellation token from QueryContext and throws
/// folly::FutureCancellation if the operation has been cancelled.
/// @param query_context Pointer to QueryContext (can be nullptr)
inline void
checkCancellation(QueryContext* query_context) {
    if (query_context == nullptr) {
        return;
    }
    auto* op_context = query_context->get_op_context();
    if (op_context != nullptr &&
        op_context->cancellation_token.isCancellationRequested()) {
        throw folly::FutureCancellation();
    }
}

}  // namespace milvus::exec
