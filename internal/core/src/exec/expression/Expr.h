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

#include <algorithm>
#include <bit>
#include <charconv>
#include <chrono>
#include <cmath>
#include <limits>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <type_traits>

#include "common/Array.h"
#include "common/StructElementOffsets.h"
#include "common/FieldDataInterface.h"
#include "common/Json.h"
#include "common/OpContext.h"
#include "common/Types.h"
#include "exec/expression/EvalCtx.h"
#include "exec/expression/ExprCacheHelper.h"
#include "exec/expression/Utils.h"
#include "exec/QueryContext.h"
#include "expr/ITypeExpr.h"
#include "index/Index.h"
#include "log/Log.h"
#include "query/PlanProto.h"
#include "segcore/SegmentSealed.h"
#include "segcore/SegmentInterface.h"
#include "segcore/SegmentGrowingImpl.h"
namespace milvus {
namespace exec {

enum class FilterType { sequential = 0, random = 1 };

// Execution path for expression evaluation.
// Determines how the expression result bitmap is produced.
enum class ExprExecPath {
    RawData,      // brute-force scan raw data
    ScalarIndex,  // pinned_index_ scalar index
    PkIndex,      // segment_->pk_range / search_ids
    TextIndex,    // segment_->GetTextIndex
    JsonStats,    // segment_->GetJsonStats
};

inline std::vector<PinWrapper<const index::IndexBase*>>
PinIndex(milvus::OpContext* op_ctx,
         const segcore::SegmentInternalInterface* segment,
         const segcore::SegmentReadSnapshot* snapshot,
         const FieldMeta& field_meta,
         const std::vector<std::string>& path = {},
         DataType data_type = DataType::NONE,
         bool any_type = false,
         bool is_array = false) {
    if (field_meta.get_data_type() == DataType::JSON) {
        auto pointer = milvus::Json::pointer(path);
        if (snapshot) {
            return snapshot->PinJsonIndex(op_ctx,
                                          field_meta.get_id(),
                                          pointer,
                                          data_type,
                                          any_type,
                                          is_array);
        }
        return segment->PinJsonIndex(op_ctx,
                                     field_meta.get_id(),
                                     pointer,
                                     data_type,
                                     any_type,
                                     is_array);
    } else {
        return snapshot ? snapshot->PinIndex(op_ctx, field_meta.get_id())
                        : segment->PinIndex(op_ctx, field_meta.get_id());
    }
}

// Logical element count of one ARRAY row, null elements included.
template <typename ArrayType>
inline size_t
ArrayRowLength(const ArrayType& row) {
    if constexpr (std::is_same_v<ArrayType, ArrayValueView>) {
        return row.size();
    } else {
        return static_cast<size_t>(row.length());
    }
}

// Subscript of an ARRAY operand (`a[i]`, `s[i][x]`), parsed from
// nested_path[0]. kWholeArrayOperand: no subscript, the operand is the whole
// row.
inline constexpr int kWholeArrayOperand = -1;
// A subscript that names no element: above INT_MAX or negative. It is never
// kWholeArrayOperand, and HasArrayElementAt / NestedArrayElementAt treat it as
// out of bounds, so the operand is UNKNOWN.
inline constexpr int kArraySubscriptOutOfRange =
    std::numeric_limits<int>::max();

inline int
ParseArraySubscript(const std::vector<std::string>& nested_path) {
    if (nested_path.empty()) {
        return kWholeArrayOperand;
    }
    const auto& text = nested_path[0];
    const char* last = text.data() + text.size();
    int index = 0;
    const auto [end, ec] = std::from_chars(text.data(), last, index);
    // The plan parser emits only decimal digits here.
    AssertInfo(ec != std::errc::invalid_argument && end == last,
               "invalid array subscript '{}'",
               text);
    if (ec == std::errc::result_out_of_range || index < 0) {
        return kArraySubscriptOutOfRange;
    }
    return index;
}

// Whether row[index] is a non-null element. A subscript that misses (out of
// bounds or a null element) evaluates to UNKNOWN.
template <typename ArrayType>
inline bool
HasArrayElementAt(const ArrayType& row, int index) {
    if (index < 0 || index == kArraySubscriptOutOfRange ||
        static_cast<size_t>(index) >= ArrayRowLength(row)) {
        return false;
    }
    if constexpr (std::is_same_v<ArrayType, ArrayValueView>) {
        return row.is_valid(index);
    } else {
        return true;
    }
}

// `s[i][tags]` on a nested Array field: the inner Array of struct element i,
// or nullopt (NULL) when element i is missing or null.
inline std::optional<ArrayValueView>
NestedArrayElementAt(const ArrayValueView& row, int index) {
    if (index < 0 || index == kArraySubscriptOutOfRange ||
        static_cast<size_t>(index) >= row.size()) {
        return std::nullopt;
    }
    auto inner = row.array_at(index);
    if (inner.is_null()) {
        return std::nullopt;
    }
    return inner;
}

// ElementType of an element-level visit that reads element validity only.
// Its batches carry a placeholder data pointer that must not be read.
struct ElementValidityOnly {};

// Mask null rows out of a filter result: wherever valid_data marks a row null
// (false), clear both the result bit and the validity bit. No-op when
// valid_data is null (a non-nullable column carries no validity array). This
// is the shared validity-masking primitive used by SegmentExpr::ApplyValidData
// and by the per-kernel sequential masking sites.
//
// Packs 64 rows into a word (the fixed-trip inner loop vectorizes) and then
// walks only the null bits via std::countr_zero. An all-valid block has no null
// bits set, so the common no-null case costs nothing. Bit-identical to the
// straightforward `if (!valid_data[i]) res[i] = valid_res[i] = false;` loop.
//
// SEQUENTIAL only: row i maps to position i. The scattered / by-offsets case
// (valid_data[offsets[i]]) is a gather and must keep its own per-row loop.
inline void
ApplyValidMask(const bool* valid_data,
               TargetBitmapView res,
               TargetBitmapView valid_res,
               const int size) {
    if (valid_data == nullptr) {
        return;
    }
    int i = 0;
    for (; i + 64 <= size; i += 64) {
        uint64_t m = 0;
        for (int k = 0; k < 64; ++k) {
            m |= uint64_t(valid_data[i + k] != 0) << k;
        }
        for (uint64_t nulls = ~m; nulls != 0; nulls &= nulls - 1) {
            const int k = std::countr_zero(nulls);
            res[i + k] = false;
            valid_res[i + k] = false;
        }
    }
    for (; i < size; i++) {
        if (!valid_data[i]) {
            res[i] = valid_res[i] = false;
        }
    }
}

inline void
ApplyValidMask(ValidityView validity,
               TargetBitmapView res,
               TargetBitmapView valid_res,
               const int size) {
    if (!validity) {
        return;
    }

    if (const auto* expanded = validity.expanded_data(); expanded != nullptr) {
        ApplyValidMask(expanded, res, valid_res, size);
        return;
    }

    const auto* packed = validity.packed_data();
    AssertInfo(packed != nullptr, "Packed validity data is missing");

    const auto read_word = [packed](int64_t bit_offset, int bit_count) {
        const auto byte_offset = bit_offset >> 3;
        const auto shift = static_cast<int>(bit_offset & 0x07);
        const auto bytes = (shift + bit_count + 7) >> 3;
        uint64_t word = 0;
        const auto low_bytes = std::min(bytes, 8);
        for (int i = 0; i < low_bytes; ++i) {
            word |= uint64_t(packed[byte_offset + i]) << (i * 8);
        }
        word >>= shift;
        if (bytes > 8) {
            word |= uint64_t(packed[byte_offset + 8]) << (64 - shift);
        }
        if (bit_count < 64) {
            word &= (uint64_t{1} << bit_count) - 1;
        }
        return word;
    };

    for (int i = 0; i < size; i += 64) {
        const auto bit_count = std::min(size - i, 64);
        auto word = read_word(validity.bit_offset() + i, bit_count);
        TargetBitmapView validity_word(&word, bit_count);
        auto res_block = res.view(i);
        auto valid_res_block = valid_res.view(i);
        res_block.inplace_and(validity_word, bit_count);
        valid_res_block.inplace_and(validity_word, bit_count);
    }
}

class Expr : public std::enable_shared_from_this<Expr> {
 public:
    Expr(DataType type,
         std::vector<std::shared_ptr<Expr>>&& inputs,
         const std::string& name,
         milvus::OpContext* op_ctx)
        : type_(type),
          inputs_(std::move(inputs)),
          name_(name),
          op_ctx_(op_ctx) {
    }

    virtual ~Expr() = default;

    const DataType&
    type() const {
        return type_;
    }

    std::string
    name() {
        return name_;
    }

    virtual void
    Eval(EvalCtx& context, VectorPtr& result) {
        ThrowInfo(ErrorCode::NotImplemented, "not implemented");
    }

    // Only move cursor to next batch
    // but not do real eval for optimization
    virtual void
    MoveCursor() {
        ThrowInfo(ErrorCode::NotImplemented, "not implemented");
    }

    void
    SetHasOffsetInput(bool has_offset_input) {
        has_offset_input_ = has_offset_input;
    }

    virtual bool
    SupportOffsetInput() {
        return true;
    }

    // Opt-in for evaluating a sequential batch by explicit element offsets.
    // The subtree must leave its sequential cursors untouched during Eval,
    // then advance them exactly once through AdvanceSequentialBatch().
    virtual bool
    CanUseOffsetsForSequentialBatch() {
        return false;
    }

    virtual void
    AdvanceSequentialBatch() {
        SetHasOffsetInput(false);
        for (auto& input : inputs_) {
            input->AdvanceSequentialBatch();
        }
    }

    virtual std::string
    ToString() const {
        ThrowInfo(ErrorCode::NotImplemented, "not implemented");
    }

    void
    SetLogicalExpression(expr::TypedExprPtr logical) {
        logical_expression_ = std::move(logical);
    }

    ExprCacheSignature
    CacheSignature() const {
        if (logical_expression_) {
            return logical_expression_->CacheSignature();
        }
        // Directly constructed physical expressions (e.g. backend tests).
        std::call_once(signature_once_, [this] { signature_ = ToString(); });
        return signature_;
    }

    // Track boolean polarity before execution. AND/OR preserve polarity;
    // NOT reverses it. Legacy EXISTS may omit matches only in positive contexts.
    virtual void
    SetFilterNegated(bool negated) {
        for (auto& input : inputs_) {
            input->SetFilterNegated(negated);
        }
    }

    // check if this expression can be executed all at once without batch iteration.
    virtual bool
    CanExecuteAllAtOnce() const {
        return false;
    }

    // set batch size to active count to execute all at once.
    // should only be called when CanExecuteAllAtOnce() returns true.
    virtual void
    SetExecuteAllAtOnce() {
        for (auto& input : inputs_) {
            input->SetExecuteAllAtOnce();
        }
    }

    // Whether a sequential (non-offset) Eval of this subtree depends on
    // EvalCtx::get_bitmap_input(), the mask of rows or elements an earlier
    // clause still needs. A caller that has to build that mask in this
    // subtree's coordinates (PhyMatchFilterExpr projects row candidates onto
    // elements) skips the work when this returns false. The subtree then
    // evaluates its whole batch, including a batch in which the mask excludes
    // every row.
    //
    // Returning true is always safe: it only keeps the mask coming. So the
    // default is true, and a class returns false only for the paths where
    // both hold:
    //  - its own Eval ignores the mask;
    //  - its Eval cannot fail because of a row's value. Callers use the mask
    //    to skip a batch in which no row is left, so a row an earlier clause
    //    excluded never reaches the expression in such a batch. An expression
    //    that can throw on a value, like INT64_MIN / -1, would turn that row
    //    into a query error.
    // A class whose Eval stops meeting either condition on such a path must
    // update its override in the same change.
    // The answer must not change after the execution path is determined.
    virtual bool
    ConsumesBitmapInput() const {
        return true;
    }

    // ConsumesBitmapInput() of a node that only hands the mask on to its
    // inputs, possibly narrowed, and makes no other use of it.
    bool
    AnyInputConsumesBitmapInput() const {
        for (const auto& input : inputs_) {
            if (input == nullptr || input->ConsumesBitmapInput()) {
                return true;
            }
        }
        return false;
    }

    virtual bool
    IsSource() const {
        return false;
    }

    // Called when this expression's output feeds a null-rejecting consumer:
    // one that treats an UNKNOWN (NULL) row exactly like FALSE, such as the
    // top-level filter, which folds UNKNOWN into the excluded set. Nodes
    // whose operands keep that property (AND/OR) override this to accept the
    // mark and propagate it to their inputs; everywhere else (in particular
    // NOT, where FALSE and UNKNOWN produce different results) the default
    // no-op stops the propagation. A marked expression need only preserve
    // the set of TRUE rows. Its output may encode UNKNOWN as valid FALSE,
    // so callers must not use validity to distinguish UNKNOWN from FALSE.
    virtual void
    MarkNullRejecting() {
    }

    // Whether this expression's result may be cached by ExprResCacheManager.
    // Cacheability propagates from children: a composite expression is
    // cacheable only if every child is. Expressions whose compact cache key
    // cannot encode their full identity override this to false.
    virtual bool
    IsCacheable() const {
        for (const auto& input : inputs_) {
            if (input && !input->IsCacheable()) {
                return false;
            }
        }
        return true;
    }

    // Per-node result-cache policy copied from the logical expression.
    // Backend enablement and raw-adapter support are checked separately.
    void
    SetResultCacheAllowed(bool allowed) {
        result_cache_allowed_ = allowed;
    }

    bool
    IsResultCacheAllowed() const {
        return result_cache_allowed_;
    }

    // Minimum segment row end covered by any evaluated growing text index in
    // this subtree, or max() when none left an uncommitted tail.
    virtual int64_t
    GrowingTextCoveredRowEnd() const {
        int64_t covered = std::numeric_limits<int64_t>::max();
        for (const auto& input : inputs_) {
            if (input) {
                covered = std::min(covered, input->GrowingTextCoveredRowEnd());
            }
        }
        return covered;
    }

    virtual bool
    CanUseNestedIndex() const {
        return false;
    }

    virtual std::optional<milvus::expr::ColumnInfo>
    GetColumnInfo() const {
        ThrowInfo(ErrorCode::NotImplemented, "not implemented");
    }

    std::vector<std::shared_ptr<Expr>>&
    GetInputsRef() {
        return inputs_;
    }

    virtual void
    PrefetchAsync(
        const std::shared_ptr<folly::CPUThreadPoolExecutor> prefetch_pool) {
        for (const auto& input : inputs_) {
            input->PrefetchAsync(prefetch_pool);
        }
    }

    virtual void
    WaitPrefetch() {
        for (const auto& input : inputs_) {
            input->WaitPrefetch();
        }
    }

    // Bind the request-scoped sealed read snapshot to this expression.
    // Called right after construction by the expression compiler; the pointer
    // is borrowed from the owning QueryContext and stays valid for the whole
    // ExecuteTask. Default no-op for expressions without per-chunk segment
    // reads.
    virtual void
    SetSnapshot(const segcore::SegmentReadSnapshot* snapshot) {
    }

 protected:
    DataType type_;
    std::vector<std::shared_ptr<Expr>> inputs_;
    std::string name_;
    milvus::OpContext* op_ctx_;

    // whether we have offset input and do expr filtering on these data
    // default is false which means we will do expr filtering on the total segment data
    bool has_offset_input_ = false;
    bool result_cache_allowed_{true};
    expr::TypedExprPtr logical_expression_;
    mutable std::once_flag signature_once_;
    mutable ExprCacheSignature signature_;
};

using ExprPtr = std::shared_ptr<milvus::exec::Expr>;

/*
 * The expr has only one column.
 */
class SegmentExpr : public Expr {
 public:
    SegmentExpr(std::vector<ExprPtr>&& input,
                const std::string& name,
                milvus::OpContext* op_ctx,
                const segcore::SegmentInternalInterface* segment,
                const FieldId field_id,
                const std::vector<std::string>& nested_path,
                const DataType value_type,
                int64_t active_count,
                int64_t batch_size,
                int32_t consistency_level,
                bool allow_any_json_cast_type = false,
                bool is_json_contains = false,
                const query::PlanOptions& plan_options = {},
                const segcore::SegmentReadSnapshot* snapshot = nullptr)
        : Expr(DataType::BOOL, std::move(input), name, op_ctx),
          segment_(const_cast<segcore::SegmentInternalInterface*>(segment)),
          snapshot_(snapshot),
          field_id_(field_id),
          nested_path_(nested_path),
          value_type_(value_type),
          allow_any_json_cast_type_(allow_any_json_cast_type),
          active_count_(active_count),
          batch_size_(batch_size),
          consistency_level_(consistency_level),
          is_json_contains_(is_json_contains),
          plan_options_(plan_options) {
        size_per_chunk_ = segment_->size_per_chunk();
        AssertInfo(
            batch_size_ > 0,
            fmt::format("expr batch size should greater than zero, but now: {}",
                        batch_size_));
        InitSegmentExpr();
    }

    virtual ~SegmentExpr();

    void
    InitSegmentExpr() {
        auto schema = snapshot_ ? snapshot_->get_schema_snapshot()
                                : segment_->get_schema_snapshot();
        auto& field_meta = (*schema)[field_id_];
        field_type_ = field_meta.get_data_type();
        is_native_list_array_ = field_meta.get_data_type() == DataType::ARRAY &&
                                field_meta.is_native_list_array();
        is_nested_array_field_ = field_meta.is_nested_array();
        is_element_nullable_ = field_meta.is_element_nullable();

        if (schema->get_primary_field_id().has_value() &&
            schema->get_primary_field_id().value() == field_id_ &&
            IsPrimaryKeyDataType(field_meta.get_data_type())) {
            is_pk_field_ = true;
            pk_type_ = field_meta.get_data_type();
        }

        // Scalar index is pinned lazily by EnsurePinnedIndex() when (and only
        // when) DetermineExecPath() commits to ExprExecPath::ScalarIndex.
        // num_index_chunk_ stays 0 here and is set to pinned_index_.size()
        // inside EnsurePinnedIndex(), so the invariant
        //   num_index_chunk_ == pinned_index_.size()
        // always holds. Pre-pin existence checks go through
        // HasCompatibleScalarIndex(), which asks the segment directly and
        // does not require a pin -- so short-circuit exec paths
        // (TextIndex/PkIndex/JsonStats) and the RawData path never pay for a
        // PinCells() cold fetch under tiered storage.

        // Snapshot field-data availability together with num_data_chunk_.
        // Execution-path selection may happen after a concurrent reopen/load;
        // both decisions must observe the same construction-time view.
        has_field_data_at_init_ = snapshot_ ? snapshot_->HasFieldData(field_id_)
                                            : segment_->HasFieldData(field_id_);
        if (has_field_data_at_init_) {
            if (segment_->is_chunked()) {
                num_data_chunk_ = NumChunkData(field_id_);
            } else {
                num_data_chunk_ = upper_div(active_count_, size_per_chunk_);
            }
        }
    }

    // Pin the scalar index cell. Called by DetermineExecPath() only after the
    // expression has committed to ExprExecPath::ScalarIndex, so the pin's
    // lifetime matches real usage: the short-circuit paths (TextIndex/PkIndex)
    // and a RawData outcome decided before the pin never call it, and the
    // scalar index cell stays cold in tiered storage. A JsonStats outcome is
    // the fallback for RawData, so it can follow a pin whose index an
    // expression then rejected. Idempotent.
    void
    EnsurePinnedIndex() {
        if (pinned_index_initialized_) {
            return;
        }
        pinned_index_initialized_ = true;
        auto schema = snapshot_ ? snapshot_->get_schema_snapshot()
                                : segment_->get_schema_snapshot();
        auto& field_meta = (*schema)[field_id_];
        pinned_index_ = PinIndex(op_ctx_,
                                 segment_,
                                 snapshot_,
                                 field_meta,
                                 nested_path_,
                                 value_type_,
                                 allow_any_json_cast_type_,
                                 is_json_contains_);
        num_index_chunk_ = pinned_index_.size();
    }

    virtual bool
    IsSource() const override {
        return true;
    }

    static bool
    ScalarIndexSupportsFastValueLookup(const index::IndexBase* idx) {
        if (idx == nullptr || idx->IsNestedIndex() || !idx->HasRawData()) {
            return false;
        }
        auto check = [idx](auto tag) {
            using T = decltype(tag);
            const auto* s = dynamic_cast<const index::ScalarIndex<T>*>(idx);
            return s != nullptr && s->SupportFastReverseLookup();
        };
        return check(bool{}) || check(int8_t{}) || check(int16_t{}) ||
               check(int32_t{}) || check(int64_t{}) || check(float{}) ||
               check(double{}) || check(std::string{});
    }

    bool
    PinnedIndexSupportsCheapValueLookup() const {
        if (num_index_chunk_ != 1 || pinned_index_.empty() ||
            field_type_ == DataType::JSON) {
            return false;
        }
        return ScalarIndexSupportsFastValueLookup(pinned_index_[0].get());
    }

    bool
    CanEvaluateByOffsets() const {
        if (segment_ == nullptr || segment_->type() != SegmentType::Sealed ||
            IsElementLevelExpression()) {
            return false;
        }
        const auto path = GetExecPath();
        if (has_field_data_at_init_ && num_data_chunk_ > 0) {
            return true;
        }
        if (path != ExprExecPath::ScalarIndex || num_index_chunk_ != 1) {
            return false;
        }
        if (IsNullOnlyOffsetLookup()) {
            return true;
        }
        return PinnedIndexSupportsCheapValueLookup();
    }

    bool
    IsHeavyScanForInFilter() const {
        if (!CanEvaluateByOffsets() || is_pk_field_ || CanUseNgramIndex()) {
            return false;
        }
        const auto path = GetExecPath();
        return path == ExprExecPath::RawData ||
               (path == ExprExecPath::ScalarIndex &&
                IsLinearScanScalarIndexPath()) ||
               (path == ExprExecPath::JsonStats && IsLinearScanJsonStatsPath());
    }

    virtual bool
    IsLinearScanScalarIndexPath() const {
        return false;
    }

    virtual bool
    IsLinearScanJsonStatsPath() const {
        return false;
    }

    // Returns [row_begin, row_end) of up to 2 representative chunks when this
    // leaf reads a multi-chunk raw-data column whose sampled cells are not yet
    // resident in memory/cache, avoiding synchronous cold loading of dozens of
    // chunks just to estimate the filter ratio.
    std::vector<std::pair<int64_t, int64_t>>
    GetColdSamplingChunkWindows(const int64_t* probe_offsets,
                                int64_t probe_count) const {
        if (!has_field_data_at_init_ || num_data_chunk_ <= 0 ||
            segment_ == nullptr || !segment_->is_chunked()) {
            return {};
        }
        const auto path = GetExecPath();
        const bool uses_index_value_lookup =
            path == ExprExecPath::ScalarIndex && num_index_chunk_ == 1 &&
            (IsNullOnlyOffsetLookup() || PinnedIndexSupportsCheapValueLookup());
        if (uses_index_value_lookup || CanUseNgramIndex() ||
            path == ExprExecPath::PkIndex || path == ExprExecPath::TextIndex ||
            (path == ExprExecPath::JsonStats && !IsLinearScanJsonStatsPath())) {
            return {};
        }
        std::shared_ptr<const segcore::SegmentReadSnapshot> snap_holder;
        const segcore::SegmentReadSnapshot* snap = snapshot_;
        if (snap == nullptr) {
            snap_holder = segment_->CaptureReadSnapshot();
            snap = snap_holder.get();
        }
        if (snap == nullptr) {
            return {};
        }
        auto col = snap->GetDataScanResources(field_id_);
        if (col == nullptr || col->CellsLoaded(probe_offsets, probe_count)) {
            return {};
        }
        const int64_t num_chunks = col->num_chunks();
        if (num_chunks <= 1) {
            return {};
        }
        std::vector<std::pair<int64_t, int64_t>> warm_windows;
        for (int64_t c = 0; c < num_chunks && warm_windows.size() < 2; ++c) {
            const int64_t sz = col->chunk_row_nums(c);
            if (sz <= 0) {
                continue;
            }
            const int64_t start = col->GetNumRowsUntilChunk(c);
            if (start < active_count_ && col->CellsLoaded(&start, 1)) {
                warm_windows.emplace_back(start,
                                          std::min(start + sz, active_count_));
            }
        }
        if (!warm_windows.empty()) {
            return warm_windows;
        }
        std::vector<std::pair<int64_t, int64_t>> cold_windows;
        const int64_t first_sz = col->chunk_row_nums(0);
        if (first_sz > 0) {
            cold_windows.emplace_back(0, std::min(first_sz, active_count_));
        }
        const int64_t last_c = num_chunks - 1;
        if (last_c > 0) {
            const int64_t last_start = col->GetNumRowsUntilChunk(last_c);
            const int64_t last_sz = col->chunk_row_nums(last_c);
            if (last_sz > 0 && last_start < active_count_) {
                cold_windows.emplace_back(
                    last_start, std::min(last_start + last_sz, active_count_));
            }
        }
        return cold_windows;
    }

    virtual bool
    IsNullOnlyOffsetLookup() const {
        return false;
    }
    void
    SetSnapshot(const segcore::SegmentReadSnapshot* snapshot) override {
        snapshot_ = snapshot;
    }

    // Metadata reads through the pinned snapshot when available, else fall
    // back to the segment (growing segments / non-pinned paths). The fallback
    // keeps every call identical to the pre-pin behavior.
    int64_t
    ChunkSize(FieldId field_id, int64_t chunk_id) const {
        return snapshot_ ? snapshot_->chunk_size(field_id, chunk_id, op_ctx_)
                         : segment_->chunk_size(field_id, chunk_id, op_ctx_);
    }

    int64_t
    NumRowsUntilChunk(FieldId field_id, int64_t chunk_id) const {
        return snapshot_ ? snapshot_->num_rows_until_chunk(
                               field_id, chunk_id, op_ctx_)
                         : segment_->num_rows_until_chunk(
                               field_id, chunk_id, op_ctx_);
    }

    std::pair<int64_t, int64_t>
    GetChunkByOffset(FieldId field_id, int64_t offset) const {
        return snapshot_
                   ? snapshot_->get_chunk_by_offset(field_id, offset, op_ctx_)
                   : segment_->get_chunk_by_offset(field_id, offset, op_ctx_);
    }

    int64_t
    NumChunkData(FieldId field_id) const {
        return snapshot_ ? snapshot_->num_chunk_data(field_id, op_ctx_)
                         : segment_->num_chunk_data(field_id, op_ctx_);
    }

    std::shared_ptr<const IStructElementOffsets>
    GetStructElementOffsets(FieldId field_id) const {
        return snapshot_ ? snapshot_->GetStructElementOffsets(field_id)
                         : segment_->GetStructElementOffsets(field_id);
    }

    // Pinned sealed chunk data view. When a request-scoped snapshot is bound,
    // read the column from the frozen published state (same generation as the
    // chunk boundaries above); otherwise fall back to the segment.
    template <typename T>
    PinWrapper<Span<T>>
    GetChunkData(FieldId field_id, int64_t chunk_id) const {
        if (snapshot_) {
            auto* column = snapshot_->GetColumn(field_id);
            AssertInfo(column != nullptr,
                       "field {} must exist when getting chunk data",
                       field_id.get());
            return column->Span(op_ctx_, chunk_id)
                .template transform<Span<T>>([](SpanBase&& span_base) {
                    return static_cast<Span<T>>(span_base);
                });
        }
        return segment_->chunk_data<T>(op_ctx_, field_id, chunk_id);
    }

    // Pinned sealed chunk view. Dispatches to the concrete column view
    // (string / array / array-value / vector-array) through the frozen
    // snapshot column; growing and non-pinned paths fall back to the segment.
    template <typename ViewType>
    PinWrapper<std::pair<std::vector<ViewType>, ValidityView>>
    GetChunkView(FieldId field_id,
                 int64_t chunk_id,
                 std::optional<std::pair<int64_t, int64_t>> offset_len =
                     std::nullopt) const {
        if (snapshot_) {
            auto* column = snapshot_->GetColumn(field_id);
            AssertInfo(column != nullptr,
                       "field {} must exist when getting chunk view",
                       field_id.get());
            if constexpr (std::is_same_v<ViewType, std::string_view>) {
                return column->StringViews(op_ctx_, chunk_id, offset_len);
            } else if constexpr (std::is_same_v<ViewType, ArrayView>) {
                return column->ArrayViews(op_ctx_, chunk_id, offset_len);
            } else if constexpr (std::is_same_v<ViewType, ArrayValueView>) {
                return column->ArrayValueViews(op_ctx_, chunk_id, offset_len);
            } else if constexpr (std::is_same_v<ViewType, VectorArrayView>) {
                return column->VectorArrayViews(op_ctx_, chunk_id, offset_len);
            } else if constexpr (std::is_same_v<ViewType, Json>) {
                auto pw = column->StringViews(op_ctx_, chunk_id, offset_len);
                auto& [string_views, valid_data] = pw.get();
                std::vector<ViewType> res;
                res.reserve(string_views.size());
                for (const auto& str_view : string_views) {
                    res.emplace_back(Json(str_view));
                }
                std::pair<std::vector<ViewType>, ValidityView> content{
                    std::move(res), std::move(valid_data)};
                return PinWrapper<
                    std::pair<std::vector<ViewType>, ValidityView>>(
                    std::move(pw), std::move(content));
            }
        }
        return segment_->chunk_view<ViewType>(
            op_ctx_, field_id, chunk_id, offset_len);
    }

    // Pinned sealed chunk views by offsets. Dispatches through the frozen
    // snapshot column; growing and non-pinned paths fall back to the segment.
    template <typename ViewType>
    PinWrapper<std::pair<std::vector<ViewType>, FixedVector<bool>>>
    GetChunkViewsByOffsets(FieldId field_id,
                           int64_t chunk_id,
                           const FixedVector<int32_t>& offsets) const {
        if (snapshot_) {
            auto* column = snapshot_->GetColumn(field_id);
            AssertInfo(column != nullptr,
                       "field {} must exist when getting chunk views by "
                       "offsets",
                       field_id.get());
            if constexpr (std::is_same_v<ViewType, std::string_view>) {
                return column->StringViewsByOffsets(op_ctx_, chunk_id, offsets);
            } else if constexpr (std::is_same_v<ViewType, Json>) {
                auto pw =
                    column->StringViewsByOffsets(op_ctx_, chunk_id, offsets);
                auto& [string_views, valid_data] = pw.get();
                std::vector<ViewType> res;
                res.reserve(string_views.size());
                for (const auto& view : string_views) {
                    res.emplace_back(view);
                }
                std::pair<std::vector<ViewType>, FixedVector<bool>> content{
                    std::move(res), std::move(valid_data)};
                return PinWrapper<
                    std::pair<std::vector<ViewType>, FixedVector<bool>>>(
                    std::move(pw), std::move(content));
            } else if constexpr (std::is_same_v<ViewType, ArrayView>) {
                return column->ArrayViewsByOffsets(op_ctx_, chunk_id, offsets);
            } else if constexpr (std::is_same_v<ViewType, ArrayValueView>) {
                return column->ArrayValueViewsByOffsets(
                    op_ctx_, chunk_id, offsets);
            }
        }
        return segment_->chunk_views_by_offsets<ViewType>(
            op_ctx_, field_id, chunk_id, offsets);
    }

    // Global row offset of (chunk, chunk_pos) within the segment.
    int64_t
    RowOffsetInSegment(size_t chunk, int64_t chunk_pos) const {
        return segment_->is_chunked()
                   ? NumRowsUntilChunk(field_id_, chunk) + chunk_pos
                   : static_cast<int64_t>(chunk) * size_per_chunk_ + chunk_pos;
    }

    ExprExecPath
    GetExecPath() const {
        EnsureExecPathDetermined();
        return exec_path_;
    }

    const segcore::SegmentInternalInterface*
    GetSegment() const {
        return segment_;
    }

    int64_t
    GetActiveCount() const {
        return active_count_;
    }

    // Opt-in contract for the composition-based RawData expression-cache
    // adapter. An undecorated expression keeps its original execution hot path.
    virtual bool
    SupportsRawExprCache() const {
        return false;
    }

    ExprCacheSignature
    GetSignatureForRawExprCache() const {
        // 3.0 raw scans preserve validity; use the raw cache domain.
        return CacheSignature().Derive(1);
    }

    // Apply field nullability to an already-initialized valid_result bitmap.
    // Pinned path reads the column from the frozen snapshot so the validity
    // data comes from the same generation as the chunk boundaries above.
    void
    ApplyFieldValidData(milvus::OpContext* op_ctx,
                        FieldId field_id,
                        int64_t chunk_id,
                        int64_t offset,
                        int64_t size,
                        TargetBitmapView valid_result) const {
        if (size == 0) {
            return;
        }
        if (snapshot_) {
            auto* column = snapshot_->GetColumn(field_id);
            AssertInfo(column != nullptr,
                       "field {} column must exist when validity is requested",
                       field_id.get());
            column->ApplyValidDataInChunk(
                op_ctx, chunk_id, offset, size, valid_result);
        } else {
            segment_->ApplyFieldValidData(
                op_ctx, field_id, chunk_id, offset, size, valid_result);
        }
    }

    // Apply field nullability for segment-level row offsets. Pinned path reads
    // the column from the frozen snapshot, same generation as all reads above.
    void
    ApplyFieldValidDataByOffsets(milvus::OpContext* op_ctx,
                                 FieldId field_id,
                                 const int64_t* offsets,
                                 int64_t count,
                                 TargetBitmapView valid_result) const {
        if (count == 0) {
            return;
        }
        if (snapshot_) {
            auto* column = snapshot_->GetColumn(field_id);
            AssertInfo(column != nullptr,
                       "field {} column must exist when validity is requested",
                       field_id.get());
            if (!column->IsNullable()) {
                return;
            }
            column->BulkIsValid(
                op_ctx,
                [&valid_result](bool is_valid, size_t i) {
                    if (!is_valid) {
                        valid_result[i] = false;
                    }
                },
                offsets,
                count);
        } else {
            segment_->ApplyFieldValidDataByOffsets(
                op_ctx, field_id, offsets, count, valid_result);
        }
    }

    void
    MoveCursorForData() {
        int64_t processed_size = 0;
        for (size_t i = current_data_chunk_; i < num_data_chunk_; i++) {
            auto data_pos =
                (i == current_data_chunk_) ? current_data_chunk_pos_ : 0;
            const auto active_remaining =
                active_count_ - RowOffsetInSegment(i, data_pos);
            if (active_remaining <= 0) {
                break;
            }
            auto size = GetDataChunkRemainingRows(i, data_pos);

            size = std::min(
                {size, batch_size_ - processed_size, active_remaining});
            if (size <= 0) {
                continue;
            }

            processed_size += size;
            current_data_chunk_ = i;
            current_data_chunk_pos_ = data_pos + size;
            if (processed_size >= batch_size_) {
                break;
            }
        }
        current_data_global_pos_ =
            RowOffsetInSegment(current_data_chunk_, current_data_chunk_pos_);
    }

    void
    MoveCursorForIndex() {
        // The index cursor is a global row position. This holds for sealed
        // segments and for growing segments with a segment-level scalar
        // index (the geometry interim R-Tree, see issue #51237).
        const auto remaining = active_count_ - current_index_chunk_pos_;
        if (remaining <= 0) {
            return;
        }
        auto size = std::min(remaining, batch_size_);

        current_index_chunk_pos_ += size;
    }

    void
    AdvanceSequentialBatch() override {
        SetHasOffsetInput(false);
        MoveCursor();
    }

    void
    MoveCursor() override {
        if (!has_offset_input_) {
            if (execute_all_at_once_) {
                // One-shot execution, no cursor movement needed.
                return;
            }
            if (UseIndexCursor()) {
                MoveCursorForIndex();
                if (snapshot_ ? snapshot_->HasFieldData(field_id_)
                              : segment_->HasFieldData(field_id_)) {
                    MoveCursorForData();
                }
            } else if (exec_path_ == ExprExecPath::JsonStats) {
                current_data_global_pos_ += std::min(
                    batch_size_, active_count_ - current_data_global_pos_);
            } else {
                // RawData, PkIndex, and TextIndex use the data cursor.
                MoveCursorForData();
            }
        }
    }

    void
    ApplyValidData(ValidityView validity,
                   TargetBitmapView res,
                   TargetBitmapView valid_res,
                   const int size) {
        ApplyValidMask(validity, res, valid_res, size);
    }

    bool
    HasExprCacheIdentity() const {
        return IsResultCacheAllowed() &&
               ExprCacheHelper::HasCacheIdentity(segment_, snapshot_);
    }

    ExprResCacheManager::Key
    MakeExprCacheKey(ExprCacheSignature signature) const {
        return ExprCacheHelper::MakeKey(
            segment_, snapshot_, std::move(signature));
    }

    // Try to load the full bitset from ExprResCache.
    // Returns true if cache hit (cached_index_chunk_res_ populated).
    // Call at the top of ByStats / ByIndex methods to skip computation.
    bool
    TryCacheGet() {
        if (!ExprResCacheManager::IsEnabled() || !HasExprCacheIdentity()) {
            return false;
        }
        bool cache_hit = false;
        RunExprCacheBestEffort([&]() {
            auto& manager = ExprResCacheManager::Instance();
            if (!manager.CanCacheSegment(segment_->type())) {
                return;
            }
            auto key = MakeExprCacheKey(CacheSignature());
            ExprResCacheManager::Value got;
            got.active_count = active_count_;
            if (manager.Get(key, got)) {
                cached_index_chunk_res_ = got.result;
                cached_index_chunk_valid_res_ = got.valid_result;
                cached_index_chunk_id_ = 0;
                cache_hit = true;
            }
        });
        return cache_hit;
    }

    // Put the current cached_index_chunk_res_ into ExprResCache.
    // Call after full bitset computation completes.
    void
    CachePut(int64_t eval_duration_us) {
        if (!ExprResCacheManager::IsEnabled() || !HasExprCacheIdentity()) {
            return;
        }
        if (!cached_index_chunk_res_ || !cached_index_chunk_valid_res_) {
            return;
        }
        RunExprCacheBestEffort([&]() {
            auto& manager = ExprResCacheManager::Instance();
            if (!manager.CanCacheSegment(segment_->type())) {
                return;
            }
            auto key = MakeExprCacheKey(CacheSignature());
            ExprResCacheManager::Value v;
            v.result = cached_index_chunk_res_;
            v.valid_result = cached_index_chunk_valid_res_;
            v.active_count = active_count_;
            v.eval_duration_us = eval_duration_us;
            manager.Put(key, v);
        });
    }

    using CacheClock = std::chrono::steady_clock;

    static int64_t
    CacheElapsedUs(CacheClock::time_point start) {
        auto elapsed_us = std::chrono::duration_cast<std::chrono::microseconds>(
                              CacheClock::now() - start)
                              .count();
        return std::max<int64_t>(elapsed_us, 1);
    }

    // The IsNotNull() virtual rebuilds a segment-sized bitmap on every
    // call (allocation + fill + AND); per-batch callers must reuse one
    // copy. The all-valid flag short-circuits per-row bitmap reads.
    template <typename Index>
    const TargetBitmap&
    GetCachedIndexValidBitmap(Index* index_ptr) {
        if (!cached_index_valid_res_) {
            cached_index_valid_res_ =
                std::make_shared<TargetBitmap>(index_ptr->IsNotNull());
            cached_index_all_valid_ = cached_index_valid_res_->all();
        }
        return *cached_index_valid_res_;
    }

    // Segment row at which the next sequential batch starts.
    int64_t
    GetCurrentPosition() {
        EnsureExecPathDetermined();
        if (exec_path_ == ExprExecPath::JsonStats) {
            return current_data_global_pos_;
        }
        auto current_chunk =
            UseIndexCursor() ? current_index_chunk_ : current_data_chunk_;
        auto current_chunk_pos = UseIndexCursor() ? current_index_chunk_pos_
                                                  : current_data_chunk_pos_;
        if (segment_->is_chunked()) {
            return UseIndexCursor() && segment_->type() == SegmentType::Sealed
                       ? current_chunk_pos
                       : NumRowsUntilChunk(field_id_, current_chunk) +
                             current_chunk_pos;
        }
        return current_chunk * size_per_chunk_ + current_chunk_pos;
    }

    int64_t
    GetNextBatchSize() {
        const auto remaining = active_count_ - GetCurrentPosition();
        return remaining <= 0 ? 0 : std::min(batch_size_, remaining);
    }

    // nullopt means exhaustion (or an empty offset input). An engaged 0 is a
    // real, non-empty row batch containing no logical ARRAY elements; positive
    // values are result counts. Every engaged batch without offset input must
    // advance its row cursor exactly once, including the engaged-zero case.
    std::optional<int64_t>
    GetNextRealBatchSize(const OffsetVector* input, bool element_level) {
        if (input != nullptr) {
            if (input->empty()) {
                return std::nullopt;
            }
            return input->size();
        } else if (element_level) {
            auto [batch_rows, elem_count] = GetNextBatchSizeForElementLevel();
            // A non-empty row batch can legitimately contain no logical
            // elements. Keep 0 distinct from exhaustion so callers still
            // advance their row cursor for this batch.
            if (batch_rows <= 0) {
                return std::nullopt;
            }
            return elem_count;
        }
        auto batch_size = GetNextBatchSize();
        if (batch_size <= 0) {
            return std::nullopt;
        }
        return batch_size;
    }

    VectorPtr
    AdvanceEmptyElementBatch(const OffsetVector* input,
                             bool element_level,
                             int64_t result_count) {
        if (!element_level || input != nullptr || result_count != 0) {
            return nullptr;
        }

        // StructElementOffsets already proved that this row batch has no logical
        // elements. Do not fetch or inspect ARRAY payloads just to make
        // progress; nullptr is reserved for expression exhaustion.
        MoveCursor();
        return std::make_shared<ColumnVector>(TargetBitmap(0, false),
                                              TargetBitmap(0, true));
    }

    // Get the next batch size for element-level processing
    // Returns: (batch_rows, elem_count) where batch_rows is number of rows to process
    // and elem_count is the total number of elements in those rows
    std::pair<int64_t, int64_t>
    GetNextBatchSizeForElementLevel() {
        auto struct_element_offsets = GetStructElementOffsets(field_id_);
        AssertInfo(struct_element_offsets != nullptr,
                   "StructElementOffsets not found for field {}",
                   field_id_.get());

        // Use index cursor or data cursor based on execution path
        auto current_chunk =
            UseIndexCursor() ? current_index_chunk_ : current_data_chunk_;
        auto current_chunk_pos = UseIndexCursor() ? current_index_chunk_pos_
                                                  : current_data_chunk_pos_;

        int64_t current_rows = 0;
        if (UseIndexCursor() && segment_->type() == SegmentType::Sealed) {
            // For sealed segment with index, position is already global
            current_rows = current_chunk_pos;
        } else if (segment_->is_chunked()) {
            current_rows =
                NumRowsUntilChunk(field_id_, current_chunk) + current_chunk_pos;
        } else {
            current_rows = current_chunk * size_per_chunk_ + current_chunk_pos;
        }

        const auto remaining = active_count_ - current_rows;
        auto batch_rows =
            remaining <= 0 ? int64_t{0} : std::min(batch_size_, remaining);

        if (batch_rows <= 0) {
            return {0, 0};
        }

        // Calculate elem_count based on global row positions
        auto [elem_start, _] =
            struct_element_offsets->ElementIDRangeOfRow(current_rows);
        auto [elem_end, __] = struct_element_offsets->ElementIDRangeOfRow(
            current_rows + batch_rows);
        auto elem_count = elem_end - elem_start;

        return {batch_rows, elem_count};
    }

    template <typename T, typename FUNC, typename... ValTypes>
    VectorPtr
    ProcessIndexChunksByOffsets(FUNC func,
                                OffsetVector* input,
                                const ValTypes&... values) {
        AssertInfo(num_index_chunk_ == 1, "scalar index chunk num must be 1");
        using IndexInnerType = std::
            conditional_t<std::is_same_v<T, std::string_view>, std::string, T>;
        using Index = index::ScalarIndex<IndexInnerType>;
        TargetBitmap valid_res(input->size());

        auto scalar_index = dynamic_cast<const Index*>(pinned_index_[0].get());
        auto* index_ptr = const_cast<Index*>(scalar_index);

        const auto& valid_result = GetCachedIndexValidBitmap(index_ptr);
        if (cached_index_all_valid_) {
            valid_res.set();
        } else {
            for (auto i = 0; i < input->size(); ++i) {
                valid_res[i] = valid_result[(*input)[i]];
            }
        }
        auto result = std::move(func.template operator()<FilterType::random>(
            index_ptr, values..., input->data()));
        return std::make_shared<ColumnVector>(std::move(result),
                                              std::move(valid_res));
    }

    // Candidate evaluator contract:
    // - every logical candidate position advances the evaluator exactly once;
    // - data == nullptr means the reader already decided the candidate result
    //   (for example candidate-mask/SkipIndex pruning or a NULL reverse
    //   lookup), so the evaluator must only advance position-indexed state by
    //   size and return;
    // - result and validity for a null batch are owned by the reader.
    //
    // This contract keeps callback-local bitmap_input cursors aligned across
    // raw-data, element-level, and scalar-index-only candidate paths.

    // when we have scalar index and index contains raw data, could go with index chunk by offsets
    template <typename T, typename BatchEvaluator, typename... ValTypes>
    int64_t
    ProcessIndexLookupByOffsets(BatchEvaluator evaluate_batch,
                                OffsetVector* input,
                                TargetBitmapView res,
                                TargetBitmapView valid_res,
                                const ValTypes&... values) {
        return ProcessIndexLookupByOffsetsImpl<T>(
            evaluate_batch, input, res, valid_res, nullptr, values...);
    }

    // Same reverse-lookup path, but candidates cleared by candidate_mask are
    // left untouched and never sent to Reverse_Lookup. The mask is indexed by
    // candidate position, not segment offset.
    template <typename T, typename BatchEvaluator, typename... ValTypes>
    int64_t
    ProcessIndexLookupByOffsetsWithMask(BatchEvaluator evaluate_batch,
                                        OffsetVector* input,
                                        TargetBitmapView res,
                                        TargetBitmapView valid_res,
                                        const TargetBitmapView& candidate_mask,
                                        const ValTypes&... values) {
        return ProcessIndexLookupByOffsetsImpl<T>(
            evaluate_batch, input, res, valid_res, &candidate_mask, values...);
    }

    // Sequential reverse-lookup over the contiguous global row range
    // [start_offset, start_offset + batch_size). This is the shape of the
    // no-offset-input index-only scan, and it avoids materializing a
    // per-batch OffsetVector solely to encode a start plus a count.
    template <typename T, typename BatchEvaluator, typename... ValTypes>
    int64_t
    ProcessIndexLookupSequentialWithMask(BatchEvaluator evaluate_batch,
                                         int64_t start_offset,
                                         int64_t batch_size,
                                         TargetBitmapView res,
                                         TargetBitmapView valid_res,
                                         const TargetBitmapView& candidate_mask,
                                         const ValTypes&... values) {
        AssertInfo(num_index_chunk_ == 1, "scalar index chunk num must be 1");
        using IndexInnerType = std::
            conditional_t<std::is_same_v<T, std::string_view>, std::string, T>;
        using Index = index::ScalarIndex<IndexInnerType>;
        auto scalar_index = dynamic_cast<const Index*>(pinned_index_[0].get());
        auto* index_ptr = const_cast<Index*>(scalar_index);
        const auto& valid_result = GetCachedIndexValidBitmap(index_ptr);
        const bool all_valid = cached_index_all_valid_;
        const bool has_candidate_mask = !candidate_mask.empty();
        AssertInfo(!has_candidate_mask ||
                       candidate_mask.size() == static_cast<size_t>(batch_size),
                   "candidate mask size {} does not match offset batch size "
                   "{}",
                   candidate_mask.size(),
                   batch_size);

        for (auto i = 0; i < batch_size; ++i) {
            if (has_candidate_mask && !candidate_mask[i]) {
                evaluate_batch.template operator()<FilterType::random>(
                    nullptr,
                    nullptr,
                    nullptr,
                    1,
                    res + i,
                    valid_res + i,
                    values...);
                continue;
            }
            auto offset = start_offset + i;
            auto raw = index_ptr->Reverse_Lookup(offset);
            if (!raw.has_value()) {
                res[i] = valid_res[i] = false;
                evaluate_batch.template operator()<FilterType::random>(
                    nullptr,
                    ValidityView{},
                    nullptr,
                    1,
                    res + i,
                    valid_res + i,
                    values...);
                continue;
            }
            T raw_data = raw.value();
            bool valid_data = all_valid || valid_result[offset];
            evaluate_batch.template operator()<FilterType::random>(
                &raw_data,
                ValidityView::FromExpanded(&valid_data),
                nullptr,
                1,
                res + i,
                valid_res + i,
                values...);
        }

        return batch_size;
    }

    template <typename T, typename BatchEvaluator, typename... ValTypes>
    int64_t
    ProcessIndexLookupByOffsetsImpl(BatchEvaluator evaluate_batch,
                                    OffsetVector* input,
                                    TargetBitmapView res,
                                    TargetBitmapView valid_res,
                                    const TargetBitmapView* candidate_mask,
                                    const ValTypes&... values) {
        AssertInfo(num_index_chunk_ == 1, "scalar index chunk num must be 1");
        using IndexInnerType = std::
            conditional_t<std::is_same_v<T, std::string_view>, std::string, T>;
        using Index = index::ScalarIndex<IndexInnerType>;
        auto scalar_index = dynamic_cast<const Index*>(pinned_index_[0].get());
        auto* index_ptr = const_cast<Index*>(scalar_index);
        const auto& valid_result = GetCachedIndexValidBitmap(index_ptr);
        const bool all_valid = cached_index_all_valid_;
        auto batch_size = input->size();
        const bool has_candidate_mask =
            candidate_mask != nullptr && !candidate_mask->empty();
        AssertInfo(!has_candidate_mask || candidate_mask->size() == batch_size,
                   "candidate mask size {} does not match offset batch size "
                   "{}",
                   candidate_mask == nullptr ? 0 : candidate_mask->size(),
                   batch_size);

        // A scalar index is one logical index chunk for the whole segment,
        // while SkipIndex statistics remain partitioned by the original data
        // chunks. Once raw field data is dropped, this path cannot recover an
        // offset's original chunk boundary, so applying chunk-0 SkipIndex to
        // the whole candidate batch is incorrect. Reverse lookup is already
        // candidate-local; evaluate every offset instead.
        for (auto i = 0; i < batch_size; ++i) {
            if (has_candidate_mask && !(*candidate_mask)[i]) {
                // Preserve the evaluator's candidate-position cursor without
                // reading or changing this already-excluded row.
                evaluate_batch.template operator()<FilterType::random>(
                    nullptr,
                    nullptr,
                    nullptr,
                    1,
                    res + i,
                    valid_res + i,
                    values...);
                continue;
            }
            auto offset = (*input)[i];
            auto raw = index_ptr->Reverse_Lookup(offset);
            if (!raw.has_value()) {
                res[i] = valid_res[i] = false;
                evaluate_batch.template operator()<FilterType::random>(
                    nullptr,
                    ValidityView{},
                    nullptr,
                    1,
                    res + i,
                    valid_res + i,
                    values...);
                continue;
            }
            T raw_data = raw.value();
            bool valid_data = all_valid || valid_result[offset];
            evaluate_batch.template operator()<FilterType::random>(
                &raw_data,
                ValidityView::FromExpanded(&valid_data),
                nullptr,
                1,
                res + i,
                valid_res + i,
                values...);
        }

        return batch_size;
    }

    // Evaluate scalar candidates selected by offset input. The segment cursor
    // does not move, but the callback may maintain a batch-local bitmap cursor.
    template <typename T, typename BatchEvaluator, typename... ValTypes>
    int64_t
    ProcessDataByOffsets(
        BatchEvaluator evaluate_batch,
        std::function<bool(const milvus::SkipIndex&, FieldId, int)> skip_func,
        OffsetVector* input,
        TargetBitmapView res,
        TargetBitmapView valid_res,
        const ValTypes&... values) {
        return ProcessDataByOffsetsImpl<T>(evaluate_batch,
                                           skip_func,
                                           input,
                                           res,
                                           valid_res,
                                           nullptr,
                                           values...);
    }

    // Candidate-mask-aware entry point for expressions whose index-only path
    // must prune before Reverse_Lookup. Raw-data callbacks still own their
    // per-row mask checks.
    template <typename T, typename BatchEvaluator, typename... ValTypes>
    int64_t
    ProcessDataByOffsetsWithMask(
        BatchEvaluator evaluate_batch,
        std::function<bool(const milvus::SkipIndex&, FieldId, int)> skip_func,
        OffsetVector* input,
        TargetBitmapView res,
        TargetBitmapView valid_res,
        const TargetBitmapView& candidate_mask,
        const ValTypes&... values) {
        return ProcessDataByOffsetsImpl<T>(evaluate_batch,
                                           skip_func,
                                           input,
                                           res,
                                           valid_res,
                                           &candidate_mask,
                                           values...);
    }

    template <typename T, typename BatchEvaluator, typename... ValTypes>
    int64_t
    ProcessDataByOffsetsImpl(
        BatchEvaluator evaluate_batch,
        std::function<bool(const milvus::SkipIndex&, FieldId, int)> skip_func,
        OffsetVector* input,
        TargetBitmapView res,
        TargetBitmapView valid_res,
        const TargetBitmapView* candidate_mask,
        const ValTypes&... values) {
        int64_t processed_size = 0;

        // index reverse lookup (only for ScalarIndex path)
        if constexpr (!std::is_same_v<T, VectorArrayView> &&
                      !std::is_same_v<T, ArrayValueView>) {
            if (UseIndexCursor() && num_data_chunk_ == 0) {
                return ProcessIndexLookupByOffsetsImpl<T>(evaluate_batch,
                                                          input,
                                                          res,
                                                          valid_res,
                                                          candidate_mask,
                                                          values...);
            }
        }

        auto skip_index = GetSkipIndex();

        // Read arbitrary offsets from non-owning view columns. Input order is
        // preserved, while adjacent candidates in the same chunk share one
        // pin and one batch-view construction.
        auto process_offset_views = [&]<typename ViewType>() -> int64_t {
            FixedVector<int32_t> batch_offsets;
            size_t input_pos = 0;
            int64_t chunk_id = 0;
            int64_t chunk_offset = 0;
            if (!input->empty()) {
                auto resolved = GetChunkByOffset(field_id_, (*input)[0]);
                chunk_id = resolved.first;
                chunk_offset = resolved.second;
            }

            while (input_pos < input->size()) {
                const auto run_chunk_id = chunk_id;
                batch_offsets.clear();
                batch_offsets.push_back(static_cast<int32_t>(chunk_offset));
                ++input_pos;
                while (input_pos < input->size()) {
                    auto resolved =
                        GetChunkByOffset(field_id_, (*input)[input_pos]);
                    chunk_id = resolved.first;
                    chunk_offset = resolved.second;
                    if (chunk_id != run_chunk_id) {
                        break;
                    }
                    batch_offsets.push_back(static_cast<int32_t>(chunk_offset));
                    ++input_pos;
                }

                auto pw = GetChunkViewsByOffsets<ViewType>(
                    field_id_, run_chunk_id, batch_offsets);
                const auto& [data_vec, valid_data] = pw.get();
                AssertInfo(data_vec.size() == batch_offsets.size(),
                           "view row count mismatch: {} vs {}",
                           data_vec.size(),
                           batch_offsets.size());

                const bool skip =
                    skip_func &&
                    skip_func(*skip_index, field_id_, run_chunk_id);
                for (size_t i = 0; i < batch_offsets.size(); ++i) {
                    const auto validity =
                        valid_data.empty()
                            ? ValidityView{}
                            : ValidityView::FromExpanded(valid_data.data() + i);
                    if (!skip) {
                        evaluate_batch.template operator()<FilterType::random>(
                            data_vec.data() + i,
                            validity,
                            nullptr,
                            1,
                            res + processed_size,
                            valid_res + processed_size,
                            values...);
                    } else {
                        ApplyValidData(validity,
                                       res + processed_size,
                                       valid_res + processed_size,
                                       1);
                        // Keep cursor-tracking callbacks aligned when the
                        // current chunk is pruned by SkipIndex.
                        evaluate_batch.template operator()<FilterType::random>(
                            nullptr,
                            ValidityView{},
                            nullptr,
                            1,
                            res + processed_size,
                            valid_res + processed_size,
                            values...);
                    }
                    ++processed_size;
                }
            }
            return input->size();
        };

        if constexpr (std::is_same_v<T, ArrayValueView>) {
            // Recursive ARRAY exposes arbitrary-offset views in both Growing
            // and Sealed segments.
            return process_offset_views.template operator()<T>();
        } else if constexpr (std::is_same_v<T, VectorArrayView>) {
            for (size_t i = 0; i < input->size(); ++i) {
                int64_t offset = (*input)[i];
                auto [chunk_id, chunk_offset] =
                    GetChunkByOffset(field_id_, offset);
                // chunk_data<VectorArrayView> would address physical rows, and
                // nullable rows may be compacted. Use chunk_view to build
                // logical VectorArrayView rows.
                auto pw = GetChunkView<VectorArrayView>(
                    field_id_,
                    chunk_id,
                    std::make_pair(chunk_offset, int64_t{1}));
                const auto& [data_vec, valid_data] = pw.get();
                if (!skip_func ||
                    !skip_func(*skip_index, field_id_, chunk_id)) {
                    evaluate_batch.template operator()<FilterType::random>(
                        data_vec.data(),
                        valid_data,
                        nullptr,
                        1,
                        res + processed_size,
                        valid_res + processed_size,
                        values...);
                } else {
                    // Chunk skipped by SkipIndex: apply valid mask, then still drive the
                    // callback on a null batch so cursor-tracking callbacks (which index
                    // bitmap_input by batch position via their processed_cursor) stay
                    // aligned — mirrors the ProcessDataChunksForChunkedSegment skip branch.
                    ApplyValidData(valid_data,
                                   res + processed_size,
                                   valid_res + processed_size,
                                   1);
                    evaluate_batch.template operator()<FilterType::random>(
                        nullptr,
                        ValidityView{},
                        nullptr,
                        1,
                        res + processed_size,
                        valid_res + processed_size,
                        values...);
                }
                processed_size++;
            }
            return input->size();
        } else if (segment_->type() == SegmentType::Sealed) {
            if constexpr (std::is_same_v<T, std::string_view> ||
                          std::is_same_v<T, Json> ||
                          std::is_same_v<T, ArrayView>) {
                return process_offset_views.template operator()<T>();
            }
            // Consecutive offsets frequently fall in the same chunk; keep the
            // pinned chunk across iterations and only re-pin/resolve when the
            // chunk id actually changes, avoiding a per-row GroupChunk pin +
            // shared_ptr lookup on storage v2.
            int64_t cached_chunk_id = -1;
            std::optional<PinWrapper<Span<T>>> pw;
            const T* chunk_base = nullptr;
            ValidityView chunk_validity;
            bool cached_skip = false;
            for (size_t i = 0; i < input->size(); ++i) {
                int64_t offset = (*input)[i];
                auto [chunk_id, chunk_offset] =
                    GetChunkByOffset(field_id_, offset);
                if (chunk_id != cached_chunk_id) {
                    pw.emplace(GetChunkData<T>(field_id_, chunk_id));
                    auto chunk = pw->get();
                    chunk_base = chunk.data();
                    chunk_validity = chunk.validity();
                    // SkipIndex is keyed by chunk alone; evaluate it once per
                    // chunk instead of once per row.
                    cached_skip = skip_func &&
                                  skip_func(*skip_index, field_id_, chunk_id);
                    cached_chunk_id = chunk_id;
                }
                const T* data = chunk_base + chunk_offset;
                const auto validity = chunk_validity.Subview(chunk_offset);
                if (!cached_skip) {
                    evaluate_batch.template operator()<FilterType::random>(
                        data,
                        validity,
                        nullptr,
                        1,
                        res + processed_size,
                        valid_res + processed_size,
                        values...);
                } else {
                    // Chunk skipped by SkipIndex: apply valid mask, then still drive the
                    // callback on a null batch so cursor-tracking callbacks (which index
                    // bitmap_input by batch position via their processed_cursor) stay
                    // aligned — mirrors the ProcessDataChunksForChunkedSegment skip branch.
                    ApplyValidData(validity,
                                   res + processed_size,
                                   valid_res + processed_size,
                                   1);
                    evaluate_batch.template operator()<FilterType::random>(
                        nullptr,
                        ValidityView{},
                        nullptr,
                        1,
                        res + processed_size,
                        valid_res + processed_size,
                        values...);
                }
                processed_size++;
            }
            return input->size();
        } else {
            // growing segment. Validity lives in chunked, append-only storage
            // (ThreadSafeValidData) whose per-chunk buffers never move, so —
            // like the sealed branch — keep the chunk base across iterations
            // and re-resolve only when the chunk id changes.
            int64_t cached_chunk_id = -1;
            std::optional<PinWrapper<Span<T>>> pw;
            const T* chunk_base = nullptr;
            ValidityView chunk_validity;
            bool cached_skip = false;
            for (size_t i = 0; i < input->size(); ++i) {
                int64_t offset = (*input)[i];
                auto chunk_id = offset / size_per_chunk_;
                auto chunk_offset = offset % size_per_chunk_;
                if (chunk_id != cached_chunk_id) {
                    pw.emplace(GetChunkData<T>(field_id_, chunk_id));
                    auto chunk = pw->get();
                    chunk_base = chunk.data();
                    chunk_validity = chunk.validity();
                    // SkipIndex is keyed by chunk alone; evaluate it once per
                    // chunk instead of once per row.
                    cached_skip = skip_func &&
                                  skip_func(*skip_index, field_id_, chunk_id);
                    cached_chunk_id = chunk_id;
                }
                const T* data = chunk_base + chunk_offset;
                const auto validity = chunk_validity.Subview(chunk_offset);
                if (!cached_skip) {
                    evaluate_batch.template operator()<FilterType::random>(
                        data,
                        validity,
                        nullptr,
                        1,
                        res + processed_size,
                        valid_res + processed_size,
                        values...);
                } else {
                    // Chunk skipped by SkipIndex: apply valid mask, then still drive the
                    // callback on a null batch so cursor-tracking callbacks (which index
                    // bitmap_input by batch position via their processed_cursor) stay
                    // aligned — mirrors the ProcessDataChunksForChunkedSegment skip branch.
                    ApplyValidData(validity,
                                   res + processed_size,
                                   valid_res + processed_size,
                                   1);
                    evaluate_batch.template operator()<FilterType::random>(
                        nullptr,
                        ValidityView{},
                        nullptr,
                        1,
                        res + processed_size,
                        valid_res + processed_size,
                        values...);
                }
                processed_size++;
            }
        }
        return input->size();
    }

    template <typename RowType>
    static size_t
    GetArrayRowSize(const RowType& row) {
        if constexpr (std::is_same_v<std::remove_cvref_t<RowType>,
                                     ArrayValueView>) {
            return row.size();
        } else {
            return static_cast<size_t>(row.length());
        }
    }

    // std::vector<bool> has no data(), so bool elements use FixedVector.
    template <typename ElementType>
    using ElementValueBuffer =
        std::conditional_t<std::is_same_v<ElementType, bool>,
                           FixedVector<bool>,
                           std::vector<ElementType>>;

    // Normalize one physical ARRAY row into batches of logical ElementType.
    // Scalar ARRAY rows expose their leaf payload, while recursive ARRAY rows
    // expose their child ArrayValueView values. The caller only sees the
    // uniform (data, valid_data, size) batch contract. A null element is
    // reported through valid_data; its value slot is a default value.
    template <typename ElementType, typename RowType, typename Consumer>
    static void
    VisitArrayElementRun(const RowType& row,
                         int32_t first_element,
                         int32_t length,
                         ElementValueBuffer<ElementType>& value_buffer,
                         FixedVector<bool>& valid_buffer,
                         Consumer&& consume) {
        using Row = std::remove_cvref_t<RowType>;
        const auto row_size = GetArrayRowSize(row);
        const auto range_end = static_cast<int64_t>(first_element) + length;
        AssertInfo(first_element >= 0 && length >= 0 &&
                       static_cast<size_t>(range_end) <= row_size,
                   "ARRAY element range [{}, {}) exceeds row size {}",
                   first_element,
                   range_end,
                   row_size);
        if (length == 0) {
            return;
        }

        // Collect the run's element validity; returns false when it has no
        // null element.
        [[maybe_unused]] auto collect_validity = [&](auto&& is_valid) {
            valid_buffer.clear();
            valid_buffer.reserve(static_cast<size_t>(length));
            bool has_null = false;
            for (int32_t i = 0; i < length; ++i) {
                const bool valid = is_valid(first_element + i);
                has_null = has_null || !valid;
                valid_buffer.push_back(valid);
            }
            return has_null;
        };
        [[maybe_unused]] auto validity = [&](bool has_null) {
            return has_null ? ValidityView::FromExpanded(valid_buffer.data())
                            : ValidityView{};
        };

        if constexpr (std::is_same_v<ElementType, ElementValidityOnly>) {
            static constexpr ElementValidityOnly kPlaceholder{};
            bool has_null = false;
            if constexpr (std::is_same_v<Row, ArrayValueView>) {
                has_null = collect_validity(
                    [&](int32_t j) { return row.is_valid(j); });
            } else if constexpr (std::is_same_v<Row, VectorArrayView>) {
                if (row.is_element_nullable()) {
                    const auto& element_valid = row.element_validity_view();
                    has_null = collect_validity(
                        [&](int32_t j) { return bool(element_valid[j]); });
                }
            }
            // Legacy ArrayView rows cannot hold a null element.
            consume(&kPlaceholder, validity(has_null), length);
        } else if constexpr (std::is_same_v<Row, ArrayValueView> &&
                             std::is_same_v<ElementType, ArrayValueView>) {
            // Recursive ARRAY: each element is an inner Array, null when the
            // inner Array itself is NULL.
            value_buffer.clear();
            value_buffer.reserve(static_cast<size_t>(length));
            for (int32_t i = 0; i < length; ++i) {
                value_buffer.push_back(row.array_at(first_element + i));
            }
            const bool has_null = collect_validity([&](int32_t j) {
                return !value_buffer[j - first_element].is_null();
            });
            consume(value_buffer.data(), validity(has_null), length);
        } else if constexpr (std::is_same_v<Row, ArrayValueView>) {
            // Element-nullable scalar ARRAY: null leaves keep their logical
            // slot and are reported invalid.
            value_buffer.clear();
            value_buffer.reserve(static_cast<size_t>(length));
            const bool has_null =
                collect_validity([&](int32_t j) { return row.is_valid(j); });
            for (int32_t i = 0; i < length; ++i) {
                value_buffer.push_back(
                    valid_buffer[i]
                        ? row.template get_data_unchecked<ElementType>(
                              first_element + i)
                        : ElementType{});
            }
            consume(value_buffer.data(), validity(has_null), length);
        } else if constexpr (std::is_same_v<ElementType, std::string_view> ||
                             std::is_same_v<ElementType, std::string> ||
                             std::is_same_v<ElementType, int8_t> ||
                             std::is_same_v<ElementType, int16_t>) {
            // String elements are not contiguous values, and INT8/INT16 are
            // physically stored as INT32. Normalize them one at a time.
            for (int32_t i = 0; i < length; ++i) {
                auto value = row.template get_data_unchecked<ElementType>(
                    first_element + i);
                consume(&value, ValidityView{}, 1);
            }
        } else {
            const auto* data =
                reinterpret_cast<const ElementType*>(row.data()) +
                first_element;
            consume(data, ValidityView{}, length);
        }
    }

    // Visit selected physical ARRAY rows while keeping their backing storage
    // pinned, then expose each selected run through the common batch-evaluator
    // contract.
    template <typename ElementType,
              typename BatchEvaluator,
              typename... ValTypes>
    size_t
    VisitArrayRowsForElementLevelByOffsets(
        int64_t chunk_id,
        const FixedVector<int32_t>& row_offsets,
        const FixedVector<int32_t>& first_elem_indices,
        const FixedVector<int32_t>& run_lengths,
        BatchEvaluator& evaluate_batch,
        TargetBitmapView res,
        TargetBitmapView valid_res,
        ElementValueBuffer<ElementType>& value_buffer,
        FixedVector<bool>& valid_buffer,
        const ValTypes&... values) {
        size_t batch_pos = 0;
        auto emit_row = [&](const auto& row, bool row_valid, size_t i) {
            AssertInfo(row_valid,
                       "StructElementOffsets references an element in null "
                       "ARRAY row {}",
                       row_offsets[i]);
            VisitArrayElementRun<ElementType>(
                row,
                first_elem_indices[i],
                run_lengths[i],
                value_buffer,
                valid_buffer,
                [&](const ElementType* data,
                    ValidityView valid_data,
                    int size) {
                    evaluate_batch.template operator()<FilterType::random>(
                        data,
                        valid_data,
                        nullptr,
                        size,
                        res + batch_pos,
                        valid_res + batch_pos,
                        values...);
                    batch_pos += static_cast<size_t>(size);
                });
        };
        auto emit_rows =
            [&](const auto* rows, ValidityView valid_data, auto&& index_at) {
                for (size_t i = 0; i < row_offsets.size(); ++i) {
                    const auto index = index_at(i);
                    emit_row(rows[index], !valid_data || valid_data[index], i);
                }
            };
        // Element-nullable and nested ARRAY rows, Growing and Sealed.
        auto emit_array_value_rows = [&]() {
            auto pw = GetChunkViewsByOffsets<ArrayValueView>(
                field_id_, chunk_id, row_offsets);
            const auto& [rows, valid_data] = pw.get();
            AssertInfo(rows.size() == row_offsets.size(),
                       "native list ARRAY row count mismatch: {} vs {}",
                       rows.size(),
                       row_offsets.size());
            emit_rows(rows.data(),
                      valid_data.empty()
                          ? ValidityView{}
                          : ValidityView::FromExpanded(valid_data.data()),
                      [](size_t i) { return i; });
        };

        if constexpr (std::is_same_v<ElementType, ArrayValueView>) {
            emit_array_value_rows();
        } else if (field_type_ == DataType::VECTOR_ARRAY) {
            if constexpr (std::is_same_v<ElementType, ElementValidityOnly>) {
                for (size_t i = 0; i < row_offsets.size(); ++i) {
                    auto pw = GetChunkView<VectorArrayView>(
                        field_id_,
                        chunk_id,
                        std::make_pair(int64_t{row_offsets[i]}, int64_t{1}));
                    const auto& [rows, valid_data] = pw.get();
                    AssertInfo(rows.size() == 1,
                               "VECTOR_ARRAY row count mismatch: {} vs 1",
                               rows.size());
                    emit_row(rows[0], !valid_data || valid_data[0], i);
                }
            } else {
                ThrowInfo(UnexpectedError,
                          "element values of VECTOR_ARRAY field {} cannot be "
                          "read as scalars",
                          field_id_.get());
            }
        } else if (is_native_list_array_) {
            emit_array_value_rows();
        } else if (segment_->type() == SegmentType::Sealed) {
            auto pw = GetChunkViewsByOffsets<ArrayView>(
                field_id_, chunk_id, row_offsets);
            const auto& [rows, valid_data] = pw.get();
            AssertInfo(rows.size() == row_offsets.size(),
                       "ARRAY row count mismatch: {} vs {}",
                       rows.size(),
                       row_offsets.size());
            emit_rows(rows.data(),
                      valid_data.empty()
                          ? ValidityView{}
                          : ValidityView::FromExpanded(valid_data.data()),
                      [](size_t i) { return i; });
        } else {
            auto pw = GetChunkData<ArrayView>(field_id_, chunk_id);
            auto chunk = pw.get();
            emit_rows(chunk.data(), chunk.validity(), [&](size_t i) {
                return static_cast<size_t>(row_offsets[i]);
            });
        }
        return batch_pos;
    }

    template <typename ElementType,
              typename BatchEvaluator,
              typename... ValTypes>
    int64_t
    VisitArrayRowsForElementLevel(int64_t chunk_id,
                                  int64_t start_offset,
                                  int64_t length,
                                  BatchEvaluator& evaluate_batch,
                                  TargetBitmapView res,
                                  TargetBitmapView valid_res,
                                  ElementValueBuffer<ElementType>& value_buffer,
                                  FixedVector<bool>& valid_buffer,
                                  const ValTypes&... values) {
        int64_t processed_elems = 0;
        // A null row contributes no elements, matching StructElementOffsets.
        auto emit_rows = [&](const auto* rows, ValidityView valid_data) {
            for (int64_t i = 0; i < length; ++i) {
                if (valid_data && !valid_data[i]) {
                    continue;
                }
                const auto& row = rows[i];
                const auto row_size = GetArrayRowSize(row);
                VisitArrayElementRun<ElementType>(
                    row,
                    0,
                    static_cast<int32_t>(row_size),
                    value_buffer,
                    valid_buffer,
                    [&](const ElementType* data,
                        ValidityView valid_data,
                        int batch_size) {
                        evaluate_batch(data,
                                       valid_data,
                                       nullptr,
                                       batch_size,
                                       res + processed_elems,
                                       valid_res + processed_elems,
                                       values...);
                        processed_elems += batch_size;
                    });
            }
        };

        // Element-nullable and nested ARRAY rows, Growing and Sealed.
        auto emit_array_value_rows = [&]() {
            auto pw = GetChunkView<ArrayValueView>(
                field_id_, chunk_id, std::make_pair(start_offset, length));
            const auto& [rows, valid_data] = pw.get();
            AssertInfo(rows.size() == static_cast<size_t>(length),
                       "native list ARRAY row count mismatch: {} vs {}",
                       rows.size(),
                       length);
            emit_rows(rows.data(), valid_data);
        };

        if constexpr (std::is_same_v<ElementType, ArrayValueView>) {
            emit_array_value_rows();
        } else if (field_type_ == DataType::VECTOR_ARRAY) {
            if constexpr (std::is_same_v<ElementType, ElementValidityOnly>) {
                auto pw = GetChunkView<VectorArrayView>(
                    field_id_, chunk_id, std::make_pair(start_offset, length));
                const auto& [rows, valid_data] = pw.get();
                AssertInfo(rows.size() == static_cast<size_t>(length),
                           "VECTOR_ARRAY row count mismatch: {} vs {}",
                           rows.size(),
                           length);
                emit_rows(rows.data(), valid_data);
            } else {
                ThrowInfo(UnexpectedError,
                          "element values of VECTOR_ARRAY field {} cannot be "
                          "read as scalars",
                          field_id_.get());
            }
        } else if (is_native_list_array_) {
            emit_array_value_rows();
        } else if (segment_->type() == SegmentType::Sealed) {
            // Legacy ARRAY rows from a Sealed segment's chunked storage.
            auto pw = GetChunkView<ArrayView>(
                field_id_, chunk_id, std::make_pair(start_offset, length));
            const auto& [rows, valid_data] = pw.get();
            AssertInfo(rows.size() == static_cast<size_t>(length),
                       "ARRAY row count mismatch: {} vs {}",
                       rows.size(),
                       length);
            emit_rows(rows.data(), valid_data);
        } else {
            // Legacy ARRAY rows from a Growing segment, stored as views.
            auto pw = GetChunkData<ArrayView>(field_id_, chunk_id);
            auto chunk = pw.get();
            emit_rows(chunk.data() + start_offset,
                      chunk.validity().Subview(start_offset));
        }
        return processed_elems;
    }

    // `s[i][tags]` used as an Array: each row of the nested Array field
    // yields the inner Array of struct element i (see NestedArrayElementAt).
    bool
    IsNestedArrayElementOperand() const {
        return is_nested_array_field_ && nested_path_.size() == 1;
    }

    // Evaluate a row-level ARRAY predicate over the batch rows or the offset
    // input. make_func.template operator()<RowType>() returns the batch
    // evaluator for rows read as RowType.
    template <typename MakeFunc, typename... ValTypes>
    int64_t
    ProcessArrayRows(MakeFunc make_func,
                     OffsetVector* input,
                     TargetBitmapView res,
                     TargetBitmapView valid_res,
                     const ValTypes&... values) {
        auto process = [&]<typename RowType>() -> int64_t {
            auto func = make_func.template operator()<RowType>();
            if (has_offset_input_) {
                return ProcessDataByOffsets<RowType>(
                    func, nullptr, input, res, valid_res, values...);
            }
            return ProcessDataChunks<RowType>(
                func, nullptr, res, valid_res, values...);
        };
        if (is_native_list_array_) {
            return process.template operator()<ArrayValueView>();
        }
        return process.template operator()<ArrayView>();
    }

    // Whether element-level evaluation may report a chunk pruned by skip
    // metrics without reading it. A pruned chunk yields FALSE for all of its
    // elements, which would turn a null element's UNKNOWN into FALSE.
    bool
    CanSkipElementLevelChunks(
        const std::function<bool(const milvus::SkipIndex&, FieldId, int)>&
            skip_func) const {
        return static_cast<bool>(skip_func) && !is_element_nullable_;
    }

    const TargetBitmap&
    GetCachedElementIndexValidBitmap() {
        if (cached_index_valid_res_) {
            return *cached_index_valid_res_;
        }
        AssertInfo(num_index_chunk_ == 1 && !pinned_index_.empty(),
                   "scalar index should have exactly 1 chunk, got {}",
                   num_index_chunk_);
        auto get_typed = [this]<typename ElemT>() -> const TargetBitmap& {
            using Index = index::ScalarIndex<ElemT>;
            const auto* reader =
                dynamic_cast<const Index*>(pinned_index_[0].get());
            AssertInfo(reader != nullptr, "element index type mismatch");
            return GetCachedIndexValidBitmap(const_cast<Index*>(reader));
        };
        auto schema = snapshot_ ? snapshot_->get_schema_snapshot()
                                : segment_->get_schema_snapshot();
        const auto element_type = (*schema)[field_id_].get_element_type();
        switch (element_type) {
            case DataType::BOOL:
                return get_typed.template operator()<bool>();
            case DataType::INT8:
                return get_typed.template operator()<int8_t>();
            case DataType::INT16:
                return get_typed.template operator()<int16_t>();
            case DataType::INT32:
                return get_typed.template operator()<int32_t>();
            case DataType::INT64:
            case DataType::TIMESTAMPTZ:
                return get_typed.template operator()<int64_t>();
            case DataType::FLOAT:
                return get_typed.template operator()<float>();
            case DataType::DOUBLE:
                return get_typed.template operator()<double>();
            case DataType::STRING:
            case DataType::VARCHAR:
            case DataType::TEXT:
                return get_typed.template operator()<std::string>();
            default:
                ThrowInfo(UnexpectedError,
                          "unsupported element type: {}",
                          element_type);
        }
    }

    template <typename T>
    TargetBitmap
    ProcessElementRangeValidity(OffsetVector* input, int64_t elem_count) {
        return ProcessElementValidity(input, elem_count);
    }

    // Element validity (1 = the element is not null) of the next element
    // batch, or of the element ids in input. Without input it consumes the
    // batch like an evaluation. Fields without null elements are not read.
    TargetBitmap
    ProcessElementValidity(OffsetVector* input, int64_t elem_count) {
        if (is_element_nullable_ && UseIndexCursor()) {
            const auto& bitmap = GetCachedElementIndexValidBitmap();
            if (input != nullptr) {
                AssertInfo(
                    static_cast<int64_t>(input->size()) == elem_count,
                    "element offset input size {} does not match expected {}",
                    input->size(),
                    elem_count);
                TargetBitmap valid(elem_count, true);
                if (!cached_index_all_valid_) {
                    for (int64_t i = 0; i < elem_count; ++i) {
                        const auto elem_id = (*input)[i];
                        AssertInfo(elem_id >= 0 && static_cast<size_t>(
                                                       elem_id) < bitmap.size(),
                                   "element offset {} is outside index "
                                   "validity size {}",
                                   elem_id,
                                   bitmap.size());
                        valid[i] = bitmap[elem_id];
                    }
                }
                return valid;
            }
            // Index validity is in element coordinates, but the cursor counts rows.
            const auto offsets = GetStructElementOffsets(field_id_);
            AssertInfo(offsets != nullptr,
                       "StructElementOffsets not found for field {}",
                       field_id_.get());
            const auto start =
                offsets->ElementIDRangeOfRow(current_index_chunk_pos_).first;
            AssertInfo(
                start + elem_count <= static_cast<int64_t>(bitmap.size()),
                "index validity covers {} elements, batch needs [{}, {})",
                bitmap.size(),
                start,
                start + elem_count);
            TargetBitmap valid;
            valid.append(bitmap, start, elem_count);
            MoveCursorForIndex();
            return valid;
        }
        TargetBitmap valid(elem_count, true);
        if (!is_element_nullable_) {
            if (input == nullptr) {
                MoveCursor();
            }
            return valid;
        }
        TargetBitmap unused(elem_count, true);
        auto mark_nulls = []<FilterType filter_type = FilterType::sequential>(
            const ElementValidityOnly* data,
            ValidityView valid_data,
            const int32_t* offsets,
            const int size,
            TargetBitmapView res,
            TargetBitmapView valid_res) {
            if (data == nullptr || !valid_data) {
                return;
            }
            for (int i = 0; i < size; ++i) {
                if (!valid_data[i]) {
                    res[i] = false;
                }
            }
        };
        const auto processed =
            input != nullptr
                ? ProcessElementLevelByOffsets<ElementValidityOnly>(
                      mark_nulls,
                      nullptr,
                      input,
                      TargetBitmapView(valid),
                      TargetBitmapView(unused))
                : ProcessDataChunksForElementLevel<ElementValidityOnly>(
                      mark_nulls,
                      nullptr,
                      TargetBitmapView(valid),
                      TargetBitmapView(unused));
        AssertInfo(processed == elem_count,
                   "element validity covers {} elements, expected {}",
                   processed,
                   elem_count);
        return valid;
    }

    // Process element-level data by element IDs. Consecutive element IDs from
    // the same row are grouped into runs, and consecutive runs in the same
    // chunk share one row fetch.
    template <typename ElementType,
              typename BatchEvaluator,
              typename... ValTypes>
    int64_t
    ProcessElementLevelByOffsets(
        BatchEvaluator evaluate_batch,
        std::function<bool(const milvus::SkipIndex&, FieldId, int)> skip_func,
        OffsetVector* element_ids,
        TargetBitmapView res,
        TargetBitmapView valid_res,
        const ValTypes&... values) {
        if (element_ids->empty()) {
            return 0;
        }
        if (raw_data_prefetch_deferred_) {
            EnsureRawDataPrefetched();
        }

        auto struct_element_offsets = GetStructElementOffsets(field_id_);
        AssertInfo(struct_element_offsets != nullptr,
                   "StructElementOffsets not found for field {}",
                   field_id_.get());

        auto skip_index = GetSkipIndex();

        // The element ids arriving here come from
        // RowOffsetsToElementOffsets, which emits each row's element ids
        // CONSECUTIVELY ASCENDING. Exploit that: resolve (row, elem_idx)
        // ONCE per run of consecutive ids inside one row, instead of one
        // binary search + one chunk lookup + one ArrayView fetch per
        // element. The run assumption is guarded per element (any id
        // that is not the expected consecutive one simply starts a fresh
        // run), so correctness never depends on the input being sorted.
        size_t processed_size = 0;
        size_t i = 0;

        // Reuse these buffers to avoid repeated heap allocations. The first
        // three contain one entry per run: its row offset within the chunk,
        // first element index within the row, and element count.
        FixedVector<int32_t> offsets;
        FixedVector<int32_t> first_elem_indices;
        FixedVector<int32_t> run_lengths;
        ElementValueBuffer<ElementType> value_buffer;
        FixedVector<bool> valid_buffer;
        const bool use_skip = CanSkipElementLevelChunks(skip_func);

        struct RunInfo {
            int32_t row_id;
            int32_t first_elem_idx;
            int32_t length;
        };

        // Resolve the run starting at input position pos. One row resolution
        // covers every consecutive element id of that row.
        auto resolve_run = [&](size_t pos) -> RunInfo {
            int32_t element_id = (*element_ids)[pos];
            const auto row =
                struct_element_offsets->ElementIDToRowInfo(element_id);
            int64_t max_run = std::min<int64_t>(
                row.row_element_end - element_id, element_ids->size() - pos);
            int64_t run_len = 1;
            while (run_len < max_run &&
                   (*element_ids)[pos + run_len] == element_id + run_len) {
                ++run_len;
            }
            return {
                row.row_id, row.element_index, static_cast<int32_t>(run_len)};
        };

        while (i < element_ids->size()) {
            // Start of a new chunk batch
            auto run = resolve_run(i);
            auto [chunk_id, chunk_offset] =
                GetChunkByOffset(field_id_, run.row_id);

            // Collect consecutive runs belonging to the same chunk
            offsets.clear();
            first_elem_indices.clear();
            run_lengths.clear();
            offsets.push_back(chunk_offset);
            first_elem_indices.push_back(run.first_elem_idx);
            run_lengths.push_back(run.length);

            size_t batch_start = i;
            i += run.length;

            while (i < element_ids->size()) {
                auto next_run = resolve_run(i);
                auto [next_chunk_id, next_chunk_offset] =
                    GetChunkByOffset(field_id_, next_run.row_id);

                if (next_chunk_id != chunk_id) {
                    break;  // Different chunk, process current batch
                }

                offsets.push_back(next_chunk_offset);
                first_elem_indices.push_back(next_run.first_elem_idx);
                run_lengths.push_back(next_run.length);
                i += next_run.length;
            }

            const auto batch_size = i - batch_start;
            const auto eval_size = static_cast<int>(batch_size);
            const bool chunk_active =
                !use_skip || !skip_func(*skip_index, field_id_, chunk_id);

            if (!chunk_active) {
                // Keep cursor-tracking evaluators aligned with offset input
                // even though SkipIndex eliminated this entire chunk batch.
                evaluate_batch.template operator()<FilterType::random>(
                    nullptr,
                    ValidityView{},
                    nullptr,
                    eval_size,
                    res + processed_size,
                    valid_res + processed_size,
                    values...);
                processed_size += batch_size;
                continue;
            }

            // Fetch one physical ARRAY row per run, then expose each run's
            // logical elements through the common batch-evaluator contract.
            const auto batch_pos =
                VisitArrayRowsForElementLevelByOffsets<ElementType>(
                    chunk_id,
                    offsets,
                    first_elem_indices,
                    run_lengths,
                    evaluate_batch,
                    res + processed_size,
                    valid_res + processed_size,
                    value_buffer,
                    valid_buffer,
                    values...);
            AssertInfo(batch_pos == batch_size,
                       "ARRAY element batch size mismatch: {} vs {}",
                       batch_pos,
                       batch_size);

            processed_size += batch_size;
        }

        return processed_size;
    }

    // Process element-level data without offset input
    // This is the counterpart of ProcessDataChunks for element-level expressions
    // Iterates over rows in batch, but returns element-level results
    // The caller must pre-allocate res/valid_res with elem_count size (from GetNextBatchSizeForElementLevel)
    template <typename ElementType,
              typename BatchEvaluator,
              typename... ValTypes>
    int64_t
    ProcessDataChunksForElementLevel(
        BatchEvaluator evaluate_batch,
        std::function<bool(const milvus::SkipIndex&, FieldId, int)> skip_func,
        TargetBitmapView res,
        TargetBitmapView valid_res,
        const ValTypes&... values) {
        static_assert(!std::is_same_v<ElementType, Json>,
                      "Json element type is not supported for "
                      "element-level filtering");

        auto struct_element_offsets = GetStructElementOffsets(field_id_);
        AssertInfo(struct_element_offsets != nullptr,
                   "StructElementOffsets not found for field {}",
                   field_id_.get());

        int64_t processed_rows = 0;
        int64_t processed_elems = 0;
        ElementValueBuffer<ElementType> value_buffer;
        FixedVector<bool> valid_buffer;
        const bool use_skip = CanSkipElementLevelChunks(skip_func);

        EnsureRawDataPrefetched();

        for (size_t i = current_data_chunk_; i < num_data_chunk_; i++) {
            auto data_pos =
                i == current_data_chunk_ ? current_data_chunk_pos_ : 0;
            const auto row_start = RowOffsetInSegment(i, data_pos);
            const auto active_remaining = active_count_ - row_start;
            if (active_remaining <= 0) {
                break;
            }
            auto size = GetDataChunkRemainingRows(i, data_pos);
            size = std::min(
                {size, batch_size_ - processed_rows, active_remaining});
            if (size <= 0) {
                continue;
            }

            auto get_element_count = [&]() {
                const auto start_range =
                    struct_element_offsets->ElementIDRangeOfRow(row_start);
                const auto end_range =
                    struct_element_offsets->ElementIDRangeOfRow(row_start +
                                                                size);
                return int64_t{end_range.first - start_range.first};
            };

            auto skip_index = GetSkipIndex();
            const bool chunk_active =
                !use_skip || !skip_func(*skip_index, field_id_, i);
            if (!chunk_active) {
                // StructElementOffsets defines the logical flattened address space:
                // null ARRAY rows contribute zero elements even if storage
                // retains a physical payload. Derive the skipped span without
                // reading that payload.
                const auto element_count = get_element_count();
                if (element_count > 0) {
                    // Keep cursor-tracking evaluators aligned with the logical
                    // element span eliminated by SkipIndex.
                    evaluate_batch(nullptr,
                                   ValidityView{},
                                   nullptr,
                                   element_count,
                                   res + processed_elems,
                                   valid_res + processed_elems,
                                   values...);
                }
                processed_elems += element_count;
            } else {
                const auto chunk_processed_elems =
                    VisitArrayRowsForElementLevel<ElementType>(
                        i,
                        data_pos,
                        size,
                        evaluate_batch,
                        res + processed_elems,
                        valid_res + processed_elems,
                        value_buffer,
                        valid_buffer,
                        values...);
                const auto element_count = get_element_count();
                AssertInfo(chunk_processed_elems == element_count,
                           "ARRAY element count mismatch: {} vs {}",
                           chunk_processed_elems,
                           element_count);
                processed_elems += chunk_processed_elems;
            }

            processed_rows += size;
            current_data_chunk_ = i;
            current_data_chunk_pos_ = data_pos + size;
            if (processed_rows >= batch_size_) {
                break;
            }
        }

        current_data_global_pos_ =
            RowOffsetInSegment(current_data_chunk_, current_data_chunk_pos_);
        return processed_elems;
    }

    // Template parameter to control whether segment offsets are needed (for GIS functions)
    template <typename T,
              bool NeedSegmentOffsets = false,
              typename FUNC,
              typename... ValTypes>
    int64_t
    ProcessDataChunksForSingleChunk(
        FUNC func,
        std::function<bool(const milvus::SkipIndex&, FieldId, int)> skip_func,
        TargetBitmapView res,
        TargetBitmapView valid_res,
        const ValTypes&... values) {
        int64_t processed_size = 0;

        for (size_t i = current_data_chunk_; i < num_data_chunk_; i++) {
            auto data_pos =
                (i == current_data_chunk_) ? current_data_chunk_pos_ : 0;
            auto size = GetDataChunkRemainingRows(i, data_pos);

            size = std::min(size, batch_size_ - processed_size);
            if (size == 0)
                continue;  //do not go empty-loop at the bound of the chunk

            auto skip_index = GetSkipIndex();
            auto process_chunk = [&](const T* data, ValidityView valid_data) {
                auto skipped =
                    skip_func && skip_func(*skip_index, field_id_, i);
                if (!skipped) {
                    if constexpr (NeedSegmentOffsets) {
                        // For GIS functions: construct segment offsets array
                        std::vector<int32_t> segment_offsets_array(size);
                        for (int64_t j = 0; j < size; ++j) {
                            segment_offsets_array[j] = static_cast<int32_t>(
                                size_per_chunk_ * i + data_pos + j);
                        }
                        func(data,
                             valid_data,
                             nullptr,
                             segment_offsets_array.data(),
                             size,
                             res + processed_size,
                             valid_res + processed_size,
                             values...);
                    } else {
                        func(data,
                             valid_data,
                             nullptr,
                             size,
                             res + processed_size,
                             valid_res + processed_size,
                             values...);
                    }
                    return;
                }

                // Chunk is skipped by SkipIndex.
                // We still need to:
                // 1. Apply valid_data to handle nullable fields
                // 2. Call func with nullptr to update internal cursors
                //    (e.g., processed_cursor for bitmap_input indexing)
                ApplyValidData(valid_data,
                               res + processed_size,
                               valid_res + processed_size,
                               size);
                if constexpr (NeedSegmentOffsets) {
                    std::vector<int32_t> segment_offsets_array(size);
                    for (int64_t j = 0; j < size; ++j) {
                        segment_offsets_array[j] = static_cast<int32_t>(
                            size_per_chunk_ * i + data_pos + j);
                    }
                    func(nullptr,
                         ValidityView{},
                         nullptr,
                         segment_offsets_array.data(),
                         size,
                         res + processed_size,
                         valid_res + processed_size,
                         values...);
                } else {
                    func(nullptr,
                         ValidityView{},
                         nullptr,
                         size,
                         res + processed_size,
                         valid_res + processed_size,
                         values...);
                }
            };

            if constexpr (std::is_same_v<T, VectorArrayView> ||
                          std::is_same_v<T, ArrayValueView>) {
                // These non-owning views must be built from their logical
                // storage layout instead of read through chunk_data<T>.
                auto pw = GetChunkView<T>(
                    field_id_, i, std::make_pair(data_pos, size));
                const auto& [data_vec, valid_data] = pw.get();
                process_chunk(data_vec.data(), valid_data);
            } else {
                auto pw = GetChunkData<T>(field_id_, i);
                auto chunk = pw.get();
                const auto validity = chunk.validity().Subview(data_pos);
                process_chunk(chunk.data() + data_pos, validity);
            }

            processed_size += size;
            if (processed_size >= batch_size_) {
                current_data_chunk_ = i;
                current_data_chunk_pos_ = data_pos + size;
                break;
            }
        }

        return processed_size;
    }

    template <typename T,
              bool NeedSegmentOffsets = false,
              typename FUNC,
              typename... ValTypes>
    int64_t
    ProcessDataChunksForChunkedSegment(
        FUNC func,
        std::function<bool(const milvus::SkipIndex&, FieldId, int)> skip_func,
        TargetBitmapView res,
        TargetBitmapView valid_res,
        const ValTypes&... values) {
        AssertInfo(segment_->type() == SegmentType::Sealed,
                   "chunked segment data processing requires a sealed "
                   "segment");
        int64_t processed_size = 0;

        // prefetch chunks to reduce cache miss latency
        if (!prefetched_) {
            std::vector<int64_t> pf_chunk_ids;
            pf_chunk_ids.reserve(num_data_chunk_ - current_data_chunk_);
            for (size_t i = current_data_chunk_; i < num_data_chunk_; i++) {
                pf_chunk_ids.push_back(i);
            }
            PrefetchChunks(field_id_, pf_chunk_ids);
            prefetched_ = true;
        }

        for (size_t i = current_data_chunk_; i < num_data_chunk_; i++) {
            auto data_pos =
                i == current_data_chunk_ ? current_data_chunk_pos_ : 0;

            auto size = GetDataChunkRemainingRows(i, data_pos);
            size = std::min(size, batch_size_ - processed_size);

            if (size == 0)
                continue;  //do not go empty-loop at the bound of the chunk
            std::vector<int32_t> segment_offsets_array(size);
            auto start_offset = NumRowsUntilChunk(field_id_, i) + data_pos;
            for (int64_t j = 0; j < size; ++j) {
                int64_t offset = start_offset + j;
                segment_offsets_array[j] = static_cast<int32_t>(offset);
            }
            auto skip_index = GetSkipIndex();
            if (!skip_func || !skip_func(*skip_index, field_id_, i)) {
                if constexpr (std::is_same_v<T, std::string_view> ||
                              std::is_same_v<T, Json> ||
                              std::is_same_v<T, ArrayView> ||
                              std::is_same_v<T, ArrayValueView> ||
                              std::is_same_v<T, VectorArrayView>) {
                    // Chunked segments expose non-owning types through view
                    // APIs; chunk_data<T> is only valid for owning types.
                    auto pw = GetChunkView<T>(
                        field_id_, i, std::make_pair(data_pos, size));
                    const auto& [data_vec, valid_data] = pw.get();

                    if constexpr (NeedSegmentOffsets) {
                        func(data_vec.data(),
                             valid_data,
                             nullptr,
                             segment_offsets_array.data(),
                             size,
                             res + processed_size,
                             valid_res + processed_size,
                             values...);
                    } else {
                        func(data_vec.data(),
                             valid_data,
                             nullptr,
                             size,
                             res + processed_size,
                             valid_res + processed_size,
                             values...);
                    }
                } else {
                    auto pw = GetChunkData<T>(field_id_, i);
                    auto chunk = pw.get();
                    const T* data = chunk.data() + data_pos;
                    const auto validity = chunk.validity().Subview(data_pos);

                    if constexpr (NeedSegmentOffsets) {
                        // For GIS functions: construct segment offsets array
                        func(data,
                             validity,
                             nullptr,
                             segment_offsets_array.data(),
                             size,
                             res + processed_size,
                             valid_res + processed_size,
                             values...);
                    } else {
                        func(data,
                             validity,
                             nullptr,
                             size,
                             res + processed_size,
                             valid_res + processed_size,
                             values...);
                    }
                }
            } else {
                // Chunk is skipped by SkipIndex.
                // We still need to:
                // 1. Apply valid_data to handle nullable fields
                // 2. Call func with nullptr to update internal cursors
                //    (e.g., processed_cursor for bitmap_input indexing)
                if constexpr (std::is_same_v<T, std::string_view> ||
                              std::is_same_v<T, Json> ||
                              std::is_same_v<T, ArrayView> ||
                              std::is_same_v<T, ArrayValueView> ||
                              std::is_same_v<T, VectorArrayView>) {
                    auto pw = GetChunkView<T>(
                        field_id_, i, std::make_pair(data_pos, size));
                    ApplyValidData(pw.get().second,
                                   res + processed_size,
                                   valid_res + processed_size,
                                   size);
                } else {
                    auto pw = GetChunkData<T>(field_id_, i);
                    auto chunk = pw.get();
                    ApplyValidData(chunk.validity().Subview(data_pos),
                                   res + processed_size,
                                   valid_res + processed_size,
                                   size);
                }
                // Call func with nullptr to update internal cursors
                if constexpr (NeedSegmentOffsets) {
                    func(nullptr,
                         ValidityView{},
                         nullptr,
                         segment_offsets_array.data(),
                         size,
                         res + processed_size,
                         valid_res + processed_size,
                         values...);
                } else {
                    func(nullptr,
                         ValidityView{},
                         nullptr,
                         size,
                         res + processed_size,
                         valid_res + processed_size,
                         values...);
                }
            }

            processed_size += size;

            if (processed_size >= batch_size_) {
                current_data_chunk_ = i;
                current_data_chunk_pos_ = data_pos + size;
                break;
            }
        }

        return processed_size;
    }

    template <typename T,
              bool NeedSegmentOffsets = false,
              typename FUNC,
              typename... ValTypes>
    int64_t
    ProcessDataChunks(
        FUNC func,
        std::function<bool(const milvus::SkipIndex&, FieldId, int)> skip_func,
        TargetBitmapView res,
        TargetBitmapView valid_res,
        const ValTypes&... values) {
        if (segment_->is_chunked()) {
            return ProcessDataChunksForChunkedSegment<T, NeedSegmentOffsets>(
                func, skip_func, res, valid_res, values...);
        } else {
            return ProcessDataChunksForSingleChunk<T, NeedSegmentOffsets>(
                func, skip_func, res, valid_res, values...);
        }
    }

    // Specialized method for ngram post-filter: processes data in a specific range
    // - Starts from segment_offset (global offset across all chunks)
    // - Processes exactly 'size' rows
    // - Does NOT modify segment state variables (current_data_chunk_, etc.)
    template <typename T, typename FUNC>
    int64_t
    ProcessDataChunkForRange(FUNC func,
                             TargetBitmapView res,
                             int64_t segment_offset,
                             int64_t size) {
        static_assert(std::is_same_v<T, std::string_view> ||
                          std::is_same_v<T, Json> ||
                          std::is_same_v<T, ArrayView>,
                      "ProcessDataChunkForRange only supports string_view, "
                      "Json, and ArrayView types");

        AssertInfo(segment_->type() == SegmentType::Sealed,
                   "ProcessDataChunkForRange requires sealed segment");

        int64_t processed_size = 0;
        int64_t remaining = size;

        // Find starting chunk and offset
        auto [start_chunk_id, start_chunk_offset] =
            GetChunkByOffset(field_id_, segment_offset);

        for (size_t chunk_id = start_chunk_id;
             chunk_id < num_data_chunk_ && remaining > 0;
             chunk_id++) {
            int64_t chunk_size = ChunkSize(field_id_, chunk_id);
            int64_t chunk_offset =
                (chunk_id == start_chunk_id) ? start_chunk_offset : 0;

            while (chunk_offset < chunk_size && remaining > 0) {
                int64_t batch_size = std::min(
                    {batch_size_, chunk_size - chunk_offset, remaining});

                auto pw =
                    GetChunkView<T>(field_id_,
                                    chunk_id,
                                    std::make_pair(chunk_offset, batch_size));
                auto data_vec = std::move(pw.get().first);

                func(data_vec.data(), batch_size, res + processed_size);

                chunk_offset += batch_size;
                processed_size += batch_size;
                remaining -= batch_size;
            }
        }

        return processed_size;
    }

    // ProcessIndexChunks: execute index query and batch results
    template <typename T, typename FUNC, typename... ValTypes>
    VectorPtr
    ProcessIndexChunks(FUNC func, const ValTypes&... values) {
        return ProcessIndexChunksImpl<T>(func, false, nullptr, values...);
    }

    // ProcessIndexChunks with func_returns_row_level flag
    // func_returns_row_level: if true, func returns row-level bitset even for nested index
    //   (used when func already handles element-to-row conversion internally)
    template <typename T, typename FUNC, typename... ValTypes>
    VectorPtr
    ProcessIndexChunksWithRowLevel(FUNC func, const ValTypes&... values) {
        return ProcessIndexChunksImpl<T>(func, true, nullptr, values...);
    }

    TargetBitmap
    GetFieldRowValidity(int64_t row_count) const {
        TargetBitmap valid_result(row_count, true);
        if (row_count == 0) {
            return valid_result;
        }

        auto offsets = GetStructElementOffsets(field_id_);
        if (offsets && offsets->HasRowValidity()) {
            AssertInfo(row_count <= offsets->GetRowCount(),
                       "struct validity row count {} exceeds mapping rows {}",
                       row_count,
                       offsets->GetRowCount());
            for (int64_t i = 0; i < row_count; ++i) {
                valid_result[i] = offsets->IsRowValid(i);
            }
            return valid_result;
        }

        int64_t processed_size = 0;
        for (int64_t chunk_id = 0;
             chunk_id < num_data_chunk_ && processed_size < row_count;
             ++chunk_id) {
            auto chunk_size = segment_->is_chunked()
                                  ? ChunkSize(field_id_, chunk_id)
                                  : size_per_chunk_;
            auto size = std::min(chunk_size, row_count - processed_size);
            if (size == 0) {
                continue;
            }
            ApplyFieldValidData(op_ctx_,
                                field_id_,
                                chunk_id,
                                0,
                                size,
                                valid_result.view() + processed_size);
            processed_size += size;
        }
        AssertInfo(processed_size == row_count,
                   "field validity row count mismatch: expected {}, got {}",
                   row_count,
                   processed_size);
        return valid_result;
    }

    template <typename T, typename FUNC, typename... ValTypes>
    VectorPtr
    ProcessIndexChunksImpl(
        FUNC func,
        bool func_returns_row_level,
        const std::conditional_t<std::is_same_v<T, std::string_view>,
                                 std::string,
                                 T>* point,
        const ValTypes&... values) {
        typedef std::
            conditional_t<std::is_same_v<T, std::string_view>, std::string, T>
                IndexInnerType;
        using Index = index::ScalarIndex<IndexInnerType>;

        AssertInfo(num_index_chunk_ == 1,
                   "scalar index should have exactly 1 chunk, got {}",
                   num_index_chunk_);

        // Cache index result (execute only once)
        if (cached_index_chunk_id_ != 0) {
            auto scalar_index =
                dynamic_cast<const Index*>(pinned_index_[0].get());
            auto* index_ptr = const_cast<Index*>(scalar_index);
            cached_is_nested_index_ = index_ptr->IsNestedIndex();

            // Only a complete row-domain result may join a flight. A nested
            // reader is eligible when func performs the element-to-row fold
            // itself; equal element and row counts do not establish this.
            const bool flight_eligible =
                !cached_is_nested_index_ || func_returns_row_level;
            const ExprCacheFlightOptions flight_options{
                op_ctx_ ? &op_ctx_->cancellation_token : nullptr};

            auto cached = ExprCacheHelper::GetOrCompute(
                IsResultCacheAllowed() ? segment_ : nullptr,
                snapshot_,
                [this]() { return CacheSignature(); },
                active_count_,
                [&]() -> ExprCacheHelper::ComputeResult {
                    if (execute_all_at_once_ && !cached_is_nested_index_ &&
                        index_ptr->Count() == active_count_) {
                        if (auto validity = index_ptr->SharedValidity()) {
                            if (point) {
                                if (auto posting =
                                        index_ptr->SharedPosting(*point)) {
                                    AssertInfo(posting->size() == active_count_,
                                               "unexpected posting size");
                                    return {TargetBitmap{},
                                            TargetBitmap{},
                                            std::move(validity),
                                            std::move(posting)};
                                }
                            }
                            auto data = func(index_ptr, values...);
                            AssertInfo(data.size() == active_count_,
                                       "unexpected index result size");
                            return {std::move(data),
                                    TargetBitmap{},
                                    std::move(validity)};
                        }
                    }
                    TargetBitmap res = func(index_ptr, values...);

                    TargetBitmap valid_res;
                    if (cached_is_nested_index_ && func_returns_row_level) {
                        valid_res = GetFieldRowValidity(active_count_);
                    } else {
                        valid_res = index_ptr->IsNotNull();
                    }
                    return {std::move(res), std::move(valid_res)};
                },
                /*enable_cache_write=*/true,
                flight_eligible ? &flight_options : nullptr);
            if (cached.column) {
                current_index_chunk_pos_ += active_count_;
                return std::move(cached.column);
            }
            cached_index_chunk_res_ = cached.result;
            cached_index_chunk_valid_res_ = cached.valid;
            cached_index_chunk_id_ = 0;
        }

        TargetBitmap result;
        TargetBitmap valid_result;

        // If func already returns row-level bitset, skip element-to-row conversion
        bool need_element_slicing =
            cached_is_nested_index_ && !func_returns_row_level;

        if (need_element_slicing) {
            // Nested index with element-level result: batch by rows, slice elements
            auto struct_element_offsets = GetStructElementOffsets(field_id_);

            auto data_pos = current_index_chunk_pos_;
            auto batch_rows = std::min(batch_size_, active_count_ - data_pos);

            // Calculate corresponding element range
            auto [elem_start, _] =
                struct_element_offsets->ElementIDRangeOfRow(data_pos);
            auto [elem_end, __] = struct_element_offsets->ElementIDRangeOfRow(
                data_pos + batch_rows);
            auto elem_count = elem_end - elem_start;

            AssertInfo(cached_index_chunk_res_->size() >=
                           static_cast<size_t>(elem_end),
                       "cached element-level index result size {} smaller "
                       "than elem_end {} (nested index required)",
                       cached_index_chunk_res_->size(),
                       elem_end);
            AssertInfo(cached_index_chunk_valid_res_->size() >=
                           static_cast<size_t>(elem_end),
                       "cached element-level valid result size {} smaller "
                       "than elem_end {} (nested index required)",
                       cached_index_chunk_valid_res_->size(),
                       elem_end);

            result.append(*cached_index_chunk_res_, elem_start, elem_count);
            valid_result.append(
                *cached_index_chunk_valid_res_, elem_start, elem_count);

            current_index_chunk_pos_ = data_pos + batch_rows;
        } else if (execute_all_at_once_ &&
                   int64_t(cached_index_chunk_res_->size()) == active_count_ &&
                   int64_t(cached_index_chunk_valid_res_->size()) ==
                       active_count_) {
            // Fast path: the cached bitmap lines up exactly with the rows
            // this query emits, so move it out with no copy. The size guard
            // keeps this branch under the same invariant as the slicing
            // branch below: on a growing segment the interim index bitmap
            // may run ahead of active_count_ under concurrent inserts (see
            // issue #51237), and moving an oversized bitmap wholesale would
            // hand downstream more rows than the batch. That case falls
            // through to the slicing branch, which bounds by active_count_
            // and asserts coverage.
            current_index_chunk_pos_ += cached_index_chunk_res_->size();
            return ExprCacheHelper::MoveToColumn(cached_index_chunk_res_,
                                                 cached_index_chunk_valid_res_);
        } else {
            // Normal index or row-level result: batch by rows directly.
            //
            // Slice by active_count_ for the same reason as
            // ProcessIndexChunksForValid(): the cached bitmap is
            // segment-global (a scalar index always has exactly one chunk),
            // while size_per_chunk_ is the raw-data chunk granularity
            // (segcore.chunkRows) and is unrelated to it. On a sealed segment
            // the two agree -- size_per_chunk() == get_row_count() -- which is
            // why bounding by size_per_chunk_ has not broken yet; today only
            // sealed segments reach here, because on growing segments
            // HasIndex() is true only for vector/geometry fields and real
            // geometry predicates take the dedicated branch in
            // GISFunctionFilterExpr::EvalForIndexSegment(). The moment a
            // scalar field gains an interim index on growing, or geometry is
            // routed through ProcessIndexChunks, size_per_chunk_ would
            // over-run the bitmap exactly as in issue #51237.
            //
            // The old third min term was also subtly wrong on its own: it
            // clamped against the bitmap's FULL length rather than the length
            // remaining after data_pos, so a bitmap shorter than the row count
            // combined with data_pos > 0 made append() read past its end.
            // Assert coverage instead, mirroring the sibling function.
            auto data_pos = current_index_chunk_pos_;
            auto size = std::min(active_count_ - data_pos, batch_size_);
            AssertInfo(
                int64_t(cached_index_chunk_res_->size()) >= data_pos + size,
                "index bitmap covers {} rows, batch needs rows "
                "[{}, {})",
                cached_index_chunk_res_->size(),
                data_pos,
                data_pos + size);
            AssertInfo(int64_t(cached_index_chunk_valid_res_->size()) >=
                           data_pos + size,
                       "index valid bitmap covers {} rows, batch needs "
                       "rows [{}, {})",
                       cached_index_chunk_valid_res_->size(),
                       data_pos,
                       data_pos + size);

            result.append(*cached_index_chunk_res_, data_pos, size);
            valid_result.append(*cached_index_chunk_valid_res_, data_pos, size);

            current_index_chunk_pos_ = data_pos + size;
        }

        return std::make_shared<ColumnVector>(std::move(result),
                                              std::move(valid_result));
    }

    template <typename T>
    TargetBitmap
    ProcessChunksForValid(bool use_index) {
        if constexpr (std::is_same_v<T, VectorArray>) {
            return ProcessDataChunksForValid<T>();
        } else {
            if (use_index) {
                // when T is ArrayView, the ScalarIndex<T> shall be ScalarIndex<ElementType>
                // NOT ScalarIndex<ArrayView>
                if constexpr (std::is_same_v<T, ArrayView>) {
                    auto schema = snapshot_ ? snapshot_->get_schema_snapshot()
                                            : segment_->get_schema_snapshot();
                    auto element_type = (*schema)[field_id_].get_element_type();
                    switch (element_type) {
                        case DataType::BOOL: {
                            return ProcessIndexChunksForValid<bool>();
                        }
                        case DataType::INT8: {
                            return ProcessIndexChunksForValid<int8_t>();
                        }
                        case DataType::INT16: {
                            return ProcessIndexChunksForValid<int16_t>();
                        }
                        case DataType::INT32: {
                            return ProcessIndexChunksForValid<int32_t>();
                        }
                        case DataType::INT64: {
                            return ProcessIndexChunksForValid<int64_t>();
                        }
                        case DataType::FLOAT: {
                            return ProcessIndexChunksForValid<float>();
                        }
                        case DataType::DOUBLE: {
                            return ProcessIndexChunksForValid<double>();
                        }
                        case DataType::STRING:
                        case DataType::VARCHAR: {
                            return ProcessIndexChunksForValid<std::string>();
                        }
                        case DataType::GEOMETRY: {
                            return ProcessIndexChunksForValid<std::string>();
                        }
                        default:
                            ThrowInfo(UnexpectedError,
                                      "unsupported element type: {}",
                                      element_type);
                    }
                } else {
                    return ProcessIndexChunksForValid<T>();
                }
            } else {
                return ProcessDataChunksForValid<T>();
            }
        }
    }

    template <typename T>
    TargetBitmap
    ProcessChunksForValidByOffsets(bool use_index, const OffsetVector& input) {
        auto batch_size = input.size();
        TargetBitmap valid_result(batch_size);
        valid_result.set();

        auto apply_field_valid_data = [&]() {
            std::vector<int64_t> offsets(input.begin(), input.end());
            ApplyFieldValidDataByOffsets(op_ctx_,
                                         field_id_,
                                         offsets.data(),
                                         batch_size,
                                         TargetBitmapView(valid_result));
        };

        if constexpr (std::is_same_v<T, VectorArray>) {
            apply_field_valid_data();
        } else {
            typedef std::conditional_t<std::is_same_v<T, std::string_view>,
                                       std::string,
                                       T>
                IndexInnerType;
            using Index = index::ScalarIndex<IndexInnerType>;

            if (use_index) {
                // when T is ArrayView, the ScalarIndex<T> shall be ScalarIndex<ElementType>
                // NOT ScalarIndex<ArrayView>
                if constexpr (std::is_same_v<T, ArrayView>) {
                    auto schema = snapshot_ ? snapshot_->get_schema_snapshot()
                                            : segment_->get_schema_snapshot();
                    auto element_type = (*schema)[field_id_].get_element_type();
                    switch (element_type) {
                        case DataType::BOOL: {
                            return ProcessChunksForValidByOffsets<bool>(
                                use_index, input);
                        }
                        case DataType::INT8: {
                            return ProcessChunksForValidByOffsets<int8_t>(
                                use_index, input);
                        }
                        case DataType::INT16: {
                            return ProcessChunksForValidByOffsets<int16_t>(
                                use_index, input);
                        }
                        case DataType::INT32: {
                            return ProcessChunksForValidByOffsets<int32_t>(
                                use_index, input);
                        }
                        case DataType::INT64: {
                            return ProcessChunksForValidByOffsets<int64_t>(
                                use_index, input);
                        }
                        case DataType::FLOAT: {
                            return ProcessChunksForValidByOffsets<float>(
                                use_index, input);
                        }
                        case DataType::DOUBLE: {
                            return ProcessChunksForValidByOffsets<double>(
                                use_index, input);
                        }
                        case DataType::STRING:
                        case DataType::VARCHAR: {
                            return ProcessChunksForValidByOffsets<std::string>(
                                use_index, input);
                        }
                        default:
                            ThrowInfo(UnexpectedError,
                                      "unsupported element type: {}",
                                      element_type);
                    }
                } else {
                    auto scalar_index =
                        dynamic_cast<const Index*>(pinned_index_[0].get());
                    auto* index_ptr = const_cast<Index*>(scalar_index);
                    const auto& res = GetCachedIndexValidBitmap(index_ptr);
                    if (!cached_index_all_valid_) {
                        for (auto i = 0; i < batch_size; ++i) {
                            valid_result[i] = res[input[i]];
                        }
                    }  // else: valid_result is already all-set
                }
            } else {
                apply_field_valid_data();
            }
        }
        return valid_result;
    }

    template <typename T>
    TargetBitmap
    ProcessDataChunksForValid() {
        TargetBitmap valid_result(GetNextBatchSize());
        valid_result.set();
        int64_t processed_size = 0;
        for (size_t i = current_data_chunk_; i < num_data_chunk_; i++) {
            auto data_pos =
                (i == current_data_chunk_) ? current_data_chunk_pos_ : 0;
            auto size = GetDataChunkRemainingRows(i, data_pos);

            size = std::min(size, batch_size_ - processed_size);
            if (size == 0)
                continue;  //do not go empty-loop at the bound of the chunk
            ApplyFieldValidData(op_ctx_,
                                field_id_,
                                i,
                                data_pos,
                                size,
                                valid_result + processed_size);

            processed_size += size;
            if (processed_size >= batch_size_) {
                current_data_chunk_ = i;
                current_data_chunk_pos_ = data_pos + size;
                break;
            }
        }
        return valid_result;
    }

    template <typename T>
    TargetBitmap
    ProcessIndexChunksForValid() {
        using IndexInnerType =
            std::conditional_t<std::is_same_v<T, std::string_view> ||
                                   std::is_same_v<T, milvus::Json>,
                               std::string,
                               T>;
        using Index = index::ScalarIndex<IndexInnerType>;

        AssertInfo(num_index_chunk_ == 1,
                   "scalar index should have exactly 1 chunk, got {}",
                   num_index_chunk_);

        // Cache valid result (execute only once)
        if (cached_index_chunk_id_ != 0) {
            auto scalar_index =
                dynamic_cast<const Index*>(pinned_index_[0].get());
            auto* index_ptr = const_cast<Index*>(scalar_index);

            cached_index_chunk_valid_res_ =
                std::make_shared<TargetBitmap>(index_ptr->IsNotNull());
            cached_index_chunk_id_ = 0;
        }

        // Process current batch.
        //
        // The cached bitmap is segment-global (a scalar index always has
        // exactly one chunk), so slice it by the rows visible to this query
        // (active_count_). Bounding by size_per_chunk_ would be wrong on a
        // growing segment, where size_per_chunk_ is the raw-data chunk
        // granularity (segcore.chunkRows) and unrelated to the index bitmap.
        // A growing segment reaches this path through the geometry interim
        // R-Tree index; its bitmap may also run ahead of active_count_ under
        // concurrent inserts, so active_count_ -- not the bitmap size --
        // decides how many rows to emit. See issue #51237.
        TargetBitmap valid_result;
        valid_result.set();

        auto data_pos = current_index_chunk_pos_;
        auto size = std::min(active_count_ - data_pos, batch_size_);
        AssertInfo(
            int64_t(cached_index_chunk_valid_res_->size()) >= data_pos + size,
            "index valid bitmap covers {} rows, batch needs "
            "rows [{}, {})",
            cached_index_chunk_valid_res_->size(),
            data_pos,
            data_pos + size);

        valid_result.append(*cached_index_chunk_valid_res_, data_pos, size);

        current_index_chunk_pos_ = data_pos + size;

        return valid_result;
    }

 protected:
    int64_t
    GetDataChunkRemainingRows(size_t chunk_id, int64_t data_pos) const {
        if (segment_->is_chunked()) {
            return ChunkSize(field_id_, chunk_id) - data_pos;
        }

        const auto chunk_start =
            static_cast<int64_t>(chunk_id) * size_per_chunk_;
        const auto chunk_rows =
            std::min(size_per_chunk_, active_count_ - chunk_start);
        return chunk_rows - data_pos;
    }

    // Check if a compatible scalar index exists for this expression.
    // Only called internally by DetermineExecPath().
    bool
    HasCompatibleScalarIndex() const {
        // Queries segment metadata directly -- no pin required, so short-
        // circuit exec paths and the RawData fallback skip the cold fetch.
        // Ngram index should be used in specific execution path (CanUseNgramIndex -> ExecNgramMatch).
        //
        // JSON indexes are tracked separately from scalar/vector/binlog
        // indexes (see SegmentInterface::HasJsonIndex), so dispatch by
        // field type to avoid widening HasIndex() semantics -- which
        // ReorderConjunctExpr and other callers rely on remaining narrow.
        bool has = (field_type_ == DataType::JSON)
                       ? (snapshot_ ? snapshot_->HasJsonIndex(field_id_)
                                    : segment_->HasJsonIndex(field_id_))
                       : (snapshot_ ? snapshot_->HasIndex(field_id_)
                                    : segment_->HasIndex(field_id_));
        return has && !CanUseNgramIndex();
    }

    static bool
    IsInt64SafeForJsonDoubleIndex(int64_t value) {
        constexpr int64_t kFirstNonInjectiveInteger = int64_t{1} << 53;
        return value > -kFirstNonInjectiveInteger &&
               value < kFirstNonInjectiveInteger;
    }

    static bool
    JsonNumericBoundRequiresPreciseInt64Comparison(
        const proto::plan::GenericValue& bound) {
        if (bound.has_int64_val()) {
            return !IsInt64SafeForJsonDoubleIndex(bound.int64_val());
        }
        if (!bound.has_float_val() || !std::isfinite(bound.float_val())) {
            return false;
        }

        // A double bound in this interval can alias a neighboring int64 when
        // JSON data or a path index converts the integer to double. Bounds
        // outside the int64 domain cannot have that ambiguity.
        constexpr double kFirstNonInjectiveInteger = 0x1p53;
        constexpr double kInt64Magnitude = 0x1p63;
        const auto value = bound.float_val();
        return (value >= kFirstNonInjectiveInteger &&
                value <= kInt64Magnitude) ||
               (value <= -kFirstNonInjectiveInteger &&
                value >= -kInt64Magnitude);
    }

 public:
    bool
    CanUseNestedIndex() const override {
        EnsureExecPathDetermined();
        return PinnedIndexIsNested();
    }

    // Ask the pinned scalar index whether `op` should run through it or fall
    // back to the raw-data scan. Pass the concrete query literal in `pattern`
    // when the caller has one (string pattern ops): an index with a cheap
    // per-literal cost bound (FMINDEX's count-first guard) uses it to decline
    // degenerate high-hit literals whose enumeration would lose to the scan.
    template <typename T>
    bool
    CanUseIndexForOp(OpType op, const std::string& pattern = "") const {
        typedef std::
            conditional_t<std::is_same_v<T, std::string_view>, std::string, T>
                IndexInnerType;
        if constexpr (!std::is_same_v<IndexInnerType, std::string>) {
            return true;
        }

        using Index = index::ScalarIndex<IndexInnerType>;
        AssertInfo(num_index_chunk_ == 1,
                   "scalar index should have exactly 1 chunk, got {}",
                   num_index_chunk_);
        auto scalar_index = dynamic_cast<const Index*>(pinned_index_[0].get());
        AssertInfo(scalar_index != nullptr, "invalid scalar index type");
        return scalar_index->ShouldUseOp(op, pattern);
    }

    template <typename T>
    bool
    IndexHasRawData() const {
        typedef std::
            conditional_t<std::is_same_v<T, std::string_view>, std::string, T>
                IndexInnerType;

        using Index = index::ScalarIndex<IndexInnerType>;

        AssertInfo(num_index_chunk_ == 1,
                   "scalar index should have exactly 1 chunk, got {}",
                   num_index_chunk_);
        auto scalar_index = dynamic_cast<const Index*>(pinned_index_[0].get());
        auto* index_ptr = const_cast<Index*>(scalar_index);
        return index_ptr->HasRawData();
    }

    bool
    HasJsonStats(FieldId field_id) const {
        return segment_->HasJsonStats(field_id);
    }

    static bool
    PathContainsInteger(const std::vector<std::string>& path) {
        for (const auto& p : path) {
            if (milvus::IsInteger(p)) {
                return true;
            }
        }
        return false;
    }

    // Check whether this expression can use JsonStats without pinning.
    // All conditions are available before execution path determination.
    bool
    CanUseJsonStatsAtInit() const {
        return plan_options_.expr_use_json_stats && HasJsonStats(field_id_) &&
               !nested_path_.empty() && !PathContainsInteger(nested_path_);
    }

    // Whether Eval() implements ExprExecPath::JsonStats for this expression.
    // Only the expressions that override this may be switched to JsonStats by
    // FallbackToJsonStatsIfEligible().
    virtual bool
    SupportsJsonStatsExecPath() const {
        return false;
    }

    // JSON shredding is a typed column scan, not an index lookup: it still
    // visits every row of the segment on every query. A JSON path index that
    // serves this expression is preferred; the shredded columns are the
    // fallback for JSON paths without a usable index. Subclasses therefore
    // decide index paths in DetermineExecPath() and leave RawData for the
    // paths they could not serve; this hook upgrades that RawData to
    // JsonStats when the segment has stats for the field.
    void
    FallbackToJsonStatsIfEligible() {
        if (exec_path_ == ExprExecPath::RawData &&
            SupportsJsonStatsExecPath() && CanUseJsonStatsAtInit()) {
            exec_path_ = ExprExecPath::JsonStats;
        }
    }

    virtual bool
    CanUseNgramIndex() const {
        return false;
    };

    // check if this expression can be executed all at once without batch iteration.
    bool
    CanExecuteAllAtOnce() const override {
        EnsureExecPathDetermined();
        return exec_path_ != ExprExecPath::RawData;
    }

    void
    SetExecuteAllAtOnce() override {
        batch_size_ = active_count_;
        execute_all_at_once_ = true;
    }

    // For the ConsumesBitmapInput() override of a leaf whose sequential
    // dispatch on a scalar value is: PkIndex -> pk index, ScalarIndex ->
    // index reader, anything else -> raw scan. The two index branches answer
    // from the index alone. The raw scan reads the mask, and so do the JSON
    // and ARRAY branches of these leaves on several paths, so those count as
    // consuming. `value_type` is the type the leaf dispatches on (the element
    // type for an element-level column).
    bool
    ScalarDispatchConsumesBitmapInput(DataType value_type) const {
        if (value_type == DataType::JSON || value_type == DataType::ARRAY) {
            return true;
        }
        EnsureExecPathDetermined();
        return exec_path_ != ExprExecPath::PkIndex &&
               exec_path_ != ExprExecPath::ScalarIndex;
    }

    // Returns true if the expression uses the ScalarIndex cursor.
    // Only ScalarIndex maintains a separate index cursor; PkIndex, TextIndex,
    // and JsonStats cache full results and slice via data cursor.
    bool
    UseIndexCursor() const {
        EnsureExecPathDetermined();
        return exec_path_ == ExprExecPath::ScalarIndex;
    }

    void
    EnsureExecPathDetermined() const {
        std::call_once(determine_exec_path_once_, [this]() {
            auto self = const_cast<SegmentExpr*>(this);
            self->DetermineExecPath();
            self->FallbackToJsonStatsIfEligible();
        });
    }

    // Determine the execution path for this expression.
    // Called from PrefetchAsync() on the prefetch pool, or lazily by direct
    // call paths that do not prefetch before evaluating expressions.
    // Subclasses should override to implement operator-specific logic.
    // The scalar index is pinned only when we commit to the ScalarIndex
    // path. Short-circuit subclass paths (TextIndex/PkIndex) bypass this
    // method entirely and never pin either; JsonStats is applied afterwards,
    // by FallbackToJsonStatsIfEligible(), to a RawData outcome.
    virtual void
    DetermineExecPath() {
        if (!HasCompatibleScalarIndex()) {
            exec_path_ = ExprExecPath::RawData;
            return;
        }
        EnsurePinnedIndex();
        // HasCompatibleScalarIndex() queries HasIndex(), which can return
        // true for a vector/binlog-index-only field or a mid-load state
        // where PinIndex() still yields nothing. Fall back to RawData when
        // the pin actually came up empty so pinned_index_ is non-empty iff
        // exec_path_ == ScalarIndex holds.
        if (pinned_index_.empty()) {
            exec_path_ = ExprExecPath::RawData;
            return;
        }
        if (IsElementLevelExpression() &&
            (pinned_index_[0].get() == nullptr ||
             !pinned_index_[0].get()->IsNestedIndex())) {
            exec_path_ = ExprExecPath::RawData;
            pinned_index_.clear();
            num_index_chunk_ = 0;
            return;
        }
        exec_path_ = ExprExecPath::ScalarIndex;
    }

    // Slice cached result bitmap for the current batch.
    // Used by all index paths (ScalarIndex, PkIndex, TextIndex, JsonStats).
    // Prerequisites: cached_result_ and cached_valid_result_ must be populated.
    VectorPtr
    SliceCachedResult() {
        auto real_batch_size = GetNextBatchSize();
        if (real_batch_size == 0) {
            return nullptr;
        }
        if (execute_all_at_once_) {
            MoveCursor();
            return ExprCacheHelper::MoveToColumn(cached_result_,
                                                 cached_valid_result_);
        }
        TargetBitmap result;
        TargetBitmap valid_result;
        result.append(
            *cached_result_, current_data_global_pos_, real_batch_size);
        valid_result.append(
            *cached_valid_result_, current_data_global_pos_, real_batch_size);
        MoveCursor();
        return std::make_shared<ColumnVector>(std::move(result),
                                              std::move(valid_result));
    }

    VectorPtr
    GatherCachedResultByOffsets(const TargetBitmap& cached_res,
                                const TargetBitmap& cached_valid_res,
                                const OffsetVector& offsets) const {
        AssertInfo(cached_res.size() == cached_valid_res.size(),
                   "cached result and validity sizes differ: {} vs {}",
                   cached_res.size(),
                   cached_valid_res.size());
        TargetBitmap result(offsets.size(), false);
        TargetBitmap valid_result(offsets.size(), false);
        for (size_t i = 0; i < offsets.size(); ++i) {
            const auto offset = offsets[i];
            AssertInfo(
                offset >= 0 && static_cast<size_t>(offset) < cached_res.size(),
                "offset {} is outside cached result size {}",
                offset,
                cached_res.size());
            result[i] = cached_res[offset];
            valid_result[i] = cached_valid_res[offset];
        }
        return std::make_shared<ColumnVector>(std::move(result),
                                              std::move(valid_result));
    }

    // Move or slice a private bitmap pair, retaining its owners (and any
    // materialization lease) when transferring the buffers to the output.
    VectorPtr
    MoveOrSliceBitmap(const std::shared_ptr<TargetBitmap>& cached_res,
                      const std::shared_ptr<TargetBitmap>& cached_valid_res,
                      int64_t pos,
                      int64_t size) {
        if (execute_all_at_once_) {
            return ExprCacheHelper::MoveToColumn(cached_res, cached_valid_res);
        }
        TargetBitmap result;
        TargetBitmap valid_result;
        result.append(*cached_res, pos, size);
        valid_result.append(*cached_valid_res, pos, size);
        return std::make_shared<ColumnVector>(std::move(result),
                                              std::move(valid_result));
    }

    // Local, uncharged bitmap paths where validity is always all-true.
    VectorPtr
    MoveOrSliceBitmap(TargetBitmap& cached_res, int64_t pos, int64_t size) {
        if (execute_all_at_once_) {
            auto valid = TargetBitmap(cached_res.size(), true);
            return std::make_shared<ColumnVector>(std::move(cached_res),
                                                  std::move(valid));
        }
        TargetBitmap result;
        result.append(cached_res, pos, size);
        return std::make_shared<ColumnVector>(std::move(result),
                                              TargetBitmap(size, true));
    }

    void
    PrefetchAsync(const std::shared_ptr<folly::CPUThreadPoolExecutor>
                      prefetch_pool) override {
        auto self = std::static_pointer_cast<SegmentExpr>(shared_from_this());
        prefetch_future_.emplace(folly::via(prefetch_pool.get(), [self]() {
            self->PrefetchOnCurrentThread();
        }));
    }

    // Execute the prefetch body without scheduling another task. This keeps
    // composition wrappers that already run on the prefetch pool from adding
    // a second queueing hop.
    void
    PrefetchOnCurrentThread() {
        if (op_ctx_ != nullptr &&
            op_ctx_->cancellation_token.isCancellationRequested()) {
            return;
        }
        EnsureExecPathDetermined();
        if (exec_path_ == ExprExecPath::RawData) {
            if (ShouldPrefetchRawDataEagerly()) {
                PrefetchRawData();
                prefetched_ = true;
            } else {
                raw_data_prefetch_deferred_ = true;
            }
        }
    }

    bool
    ShouldPrefetchRawDataEagerly() {
        if (!IsElementLevelExpression()) {
            return true;
        }

        // The prefetch worker can race with compound-expression cursor moves,
        // so inspect immutable initial-batch geometry rather than live cursor
        // state. A leading zero-element batch must not touch ARRAY payloads.
        auto struct_element_offsets = GetStructElementOffsets(field_id_);
        AssertInfo(struct_element_offsets != nullptr,
                   "StructElementOffsets not found for field {}",
                   field_id_.get());
        const auto initial_rows = std::min(batch_size_, active_count_);
        const auto elem_start =
            struct_element_offsets->ElementIDRangeOfRow(0).first;
        const auto elem_end =
            struct_element_offsets->ElementIDRangeOfRow(initial_rows).first;
        return elem_end > elem_start;
    }

    // RawData prefetch remains eager unless a leaf explicitly opts into the
    // ARRAY element-batch contract. SegmentExpr subclasses are not required to
    // implement GetColumnInfo(), so this hook must stay total at the base.
    virtual bool
    IsElementLevelExpression() const {
        return false;
    }

    // Ordinary scalar indexes return parent rows. A leaf with its own
    // element-document index can select that reader instead.
    virtual bool
    RequiresRawArrayElements() const {
        return IsElementLevelExpression();
    }

    size_t
    ComputeRawDataPrefetchStartChunk() const {
        auto first_chunk = current_data_chunk_;
        if (first_chunk >= num_data_chunk_) {
            return first_chunk;
        }

        const auto chunk_rows = GetDataChunkRemainingRows(first_chunk, 0);
        if (current_data_chunk_pos_ >= chunk_rows) {
            ++first_chunk;
        }
        return first_chunk;
    }

    size_t
    RawDataPrefetchStartChunk() const {
        return raw_data_prefetch_start_chunk_;
    }

    virtual void
    PrefetchRawData() {
        PrefetchRawData(field_id_);
    }

    void
    EnsureRawDataPrefetched() {
        if (prefetched_) {
            return;
        }

        // Eval has joined the eager future before reaching raw-data readers.
        // A deferred element-level prefetch can therefore snapshot the cursor
        // after any leading zero-element batches and keep SkipIndex pruning in
        // the expression-specific PrefetchRawData() implementation.
        raw_data_prefetch_start_chunk_ = ComputeRawDataPrefetchStartChunk();
        PrefetchRawData();
        prefetched_ = true;
        raw_data_prefetch_deferred_ = false;
    }

    std::shared_ptr<const SkipIndex>
    GetSkipIndex() const {
        return snapshot_ ? snapshot_->GetSkipIndex() : segment_->GetSkipIndex();
    }

    void
    PrefetchChunks(FieldId field_id,
                   const std::vector<int64_t>& chunk_ids) const {
        if (!snapshot_) {
            segment_->prefetch_chunks(op_ctx_, field_id, chunk_ids);
            return;
        }
        if (auto column = snapshot_->GetDataScanResources(field_id)) {
            column->PrefetchChunks(op_ctx_, chunk_ids);
        }
    }

    void
    PrefetchRawData(FieldId field_id) {
        const auto first_chunk = RawDataPrefetchStartChunk();
        if (!snapshot_ && first_chunk == 0) {
            segment_->prefetch_chunks(op_ctx_, field_id);
            return;
        }

        std::vector<int64_t> chunk_ids;
        chunk_ids.reserve(num_data_chunk_ - first_chunk);
        for (size_t i = first_chunk; i < num_data_chunk_; ++i) {
            chunk_ids.push_back(i);
        }
        PrefetchChunks(field_id, chunk_ids);
    }

    void
    WaitPrefetch() override {
        if (prefetch_future_.has_value()) {
            auto future = std::move(*prefetch_future_);
            prefetch_future_.reset();
            std::move(future).get();
            return;
        }
        EnsureExecPathDetermined();
    }

 protected:
    // Non-reentrant nested-index check for callers already inside
    // DetermineExecPath(). Do not call CanUseNestedIndex() from there because
    // it re-enters EnsureExecPathDetermined()'s std::call_once.
    bool
    PinnedIndexIsNested() const {
        if (exec_path_ != ExprExecPath::ScalarIndex || pinned_index_.empty()) {
            return false;
        }
        auto* index_ptr = pinned_index_[0].get();
        return index_ptr != nullptr && index_ptr->IsNestedIndex();
    }

    const segcore::SegmentInternalInterface* segment_;
    // Request-scoped sealed read snapshot, borrowed from the owning
    // QueryContext. Null for growing segments and non-pinned paths.
    const segcore::SegmentReadSnapshot* snapshot_{nullptr};
    const FieldId field_id_;
    bool is_pk_field_{false};
    bool is_native_list_array_{false};
    bool is_nested_array_field_{false};
    bool is_element_nullable_{false};
    DataType pk_type_;
    int64_t batch_size_;

    std::vector<std::string> nested_path_;
    DataType field_type_;
    DataType value_type_;
    bool allow_any_json_cast_type_{false};
    bool is_json_contains_{false};
    bool is_data_mode_{false};
    query::PlanOptions plan_options_;
    // Execution path determined once, preferably by PrefetchAsync() on the
    // prefetch pool. Direct callers that do not prefetch determine it lazily.
    ExprExecPath exec_path_{ExprExecPath::RawData};
    mutable std::once_flag determine_exec_path_once_;
    // Flag set by SetExecuteAllAtOnce() to enable move-based fast paths,
    // avoiding bitmap copies in ProcessIndexChunks/SliceCachedResult.
    bool execute_all_at_once_{false};
    // used for reducing cache miss latency in tiered storage
    bool prefetched_{false};
    // True only when PrefetchAsync() was requested but deliberately deferred
    // for a leading zero-element batch. A by-offset reader may resume this
    // request; iterative readers that never requested prefetch stay lazy.
    bool raw_data_prefetch_deferred_{false};
    size_t raw_data_prefetch_start_chunk_{0};
    // Scalar index is pinned lazily by EnsurePinnedIndex(). Pre-pin
    // existence checks (HasCompatibleScalarIndex) query segment metadata
    // directly, so expressions on short-circuit paths (TextIndex, PkIndex,
    // JsonStats) and RawData never force a PinCells() cold fetch. After
    // the pin, num_index_chunk_ == pinned_index_.size() always.
    std::vector<PinWrapper<const index::IndexBase*>> pinned_index_{};
    bool pinned_index_initialized_{false};

    // Snapshot taken during construction so expressions that need raw data or
    // reverse lookup choose their execution path from a consistent view.
    bool has_field_data_at_init_{false};

    int64_t active_count_{0};
    int64_t num_data_chunk_{0};
    int64_t num_index_chunk_{0};
    // State indicate position that expr computing at
    // because expr maybe called for every batch.
    int64_t current_data_chunk_{0};
    int64_t current_data_chunk_pos_{0};
    int64_t current_data_global_pos_{0};
    int64_t current_index_chunk_{0};
    int64_t current_index_chunk_pos_{0};
    int64_t size_per_chunk_{0};

    // Unified cache for all index paths (ScalarIndex, PkIndex, TextIndex, JsonStats).
    // Populated once per segment, then sliced per batch via SliceCachedResult().
    std::shared_ptr<TargetBitmap> cached_result_{nullptr};
    std::shared_ptr<TargetBitmap> cached_valid_result_{nullptr};

    // Cached scalar-index IsNotNull() bitmap for the ByOffsets paths
    // (single-index-chunk only); see GetCachedIndexValidBitmap().
    std::shared_ptr<TargetBitmap> cached_index_valid_res_{nullptr};
    bool cached_index_all_valid_{false};

    // Legacy cache fields — TODO: remove after all subclasses migrated to cached_result_.
    int64_t cached_index_chunk_id_{-1};
    std::shared_ptr<TargetBitmap> cached_index_chunk_res_{nullptr};
    std::shared_ptr<TargetBitmap> cached_index_chunk_valid_res_{nullptr};
    bool cached_is_nested_index_{false};
    std::shared_ptr<TargetBitmap> cached_match_res_{nullptr};

    int32_t consistency_level_{0};

    // Cache for ngram Phase1 result (stays independent, not part of unified path).
    std::shared_ptr<TargetBitmap> cached_phase1_res_{nullptr};

    // Accumulated latency for JSON filter metrics (in microseconds).
    // These are recorded in destructor (converted to ms) to avoid per-batch metric overhead.
    double json_filter_bruteforce_latency_us_{0.0};
    double json_filter_stats_latency_us_{0.0};
    double json_stats_shredding_latency_us_{0.0};
    double json_stats_shared_latency_us_{0.0};
    std::optional<folly::Future<folly::Unit>> prefetch_future_;
};

bool
IsLikeExpr(std::shared_ptr<Expr> expr);

void
OptimizeCompiledExprs(ExecContext* context, const std::vector<ExprPtr>& exprs);

enum class ExprScope { Row, Element };

std::vector<ExprPtr>
CompileExpressions(const std::vector<expr::TypedExprPtr>& logical_exprs,
                   ExecContext* context,
                   const std::unordered_set<std::string>& flatten_cadidates =
                       std::unordered_set<std::string>(),
                   bool enable_constant_folding = false,
                   ExprScope scope = ExprScope::Row);

std::vector<ExprPtr>
CompileInputs(const expr::TypedExprPtr& expr,
              QueryContext* config,
              const std::unordered_set<std::string>& flatten_cadidates);

ExprPtr
CompileExpression(const expr::TypedExprPtr& expr,
                  QueryContext* context,
                  const std::unordered_set<std::string>& flatten_cadidates,
                  bool enable_constant_folding);

class ExprSet {
 public:
    // null_rejecting: the consumer of these expressions' output treats
    // UNKNOWN rows exactly like FALSE (e.g. a filter that folds UNKNOWN into
    // the excluded set); lets conjunctions drop UNKNOWN rows from their
    // active sets early. See Expr::MarkNullRejecting.
    explicit ExprSet(const std::vector<expr::TypedExprPtr>& logical_exprs,
                     ExecContext* exec_ctx,
                     bool null_rejecting = false,
                     ExprScope scope = ExprScope::Row)
        : exec_ctx_(exec_ctx) {
        exprs_ = CompileExpressions(logical_exprs, exec_ctx, {}, false, scope);
        if (null_rejecting) {
            for (auto& compiled_expr : exprs_) {
                compiled_expr->MarkNullRejecting();
            }
        }
    }

    virtual ~ExprSet() = default;

    void
    Eval(EvalCtx& ctx, std::vector<VectorPtr>& results) {
        Eval(0, exprs_.size(), true, ctx, results);
    }

    virtual void
    Eval(int32_t begin,
         int32_t end,
         bool initialize,
         EvalCtx& ctx,
         std::vector<VectorPtr>& result);

    void
    Clear() {
        exprs_.clear();
    }

    const std::vector<std::shared_ptr<Expr>>&
    exprs() const {
        return exprs_;
    }

    size_t
    size() const {
        return exprs_.size();
    }

    const std::shared_ptr<Expr>&
    expr(int32_t index) const {
        return exprs_[index];
    }

    // check if all expressions can be executed all at once without batch iteration.
    // only if all expressions support this optimization.
    bool
    CanExecuteAllAtOnce() const {
        for (const auto& expr : exprs_) {
            if (!expr->CanExecuteAllAtOnce()) {
                return false;
            }
        }
        return !exprs_.empty();
    }

    // set batch size to active count to execute all at once.
    // propagates to all expressions in the set.
    void
    SetExecuteAllAtOnce() {
        for (auto& expr : exprs_) {
            expr->SetExecuteAllAtOnce();
        }
    }

    void
    PrefetchAsync(
        const std::shared_ptr<folly::CPUThreadPoolExecutor> prefetch_pool) {
        for (const auto& expr : exprs_) {
            expr->PrefetchAsync(prefetch_pool);
        }
    }

    void
    WaitPrefetch() {
        for (const auto& expr : exprs_) {
            expr->WaitPrefetch();
        }
    }

 private:
    std::vector<std::shared_ptr<Expr>> exprs_;
    ExecContext* exec_ctx_;
};

// Forward declaration for CreateTTLFieldFilterExpression
expr::TypedExprPtr
CreateTTLFieldFilterExpression(QueryContext* query_context);

// Evaluate expr_set batch by batch until the accumulated result covers
// total_rows, then fold UNKNOWN (NULL) into FALSE (data &= valid) so a
// consumer that reads only the data bits is null-rejecting by construction.
// Shared by the whole-range consumers of expressions that cannot take offset
// input: PhyIterativeFilterNode's non-native branch and boost scoring's
// non-native filter fallback. `what` names the caller in error messages.
TargetBitmap
EvalExprSetOverAllBatches(ExprSet& expr_set,
                          EvalCtx& eval_ctx,
                          int64_t total_rows,
                          const char* what);

}  //namespace exec
}  // namespace milvus
