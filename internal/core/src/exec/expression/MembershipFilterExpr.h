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

// Unified execution chain for the membership-filter expression family.
//
// PhyMembershipFilterExpr<LogicalExpr, ProbePolicy> carries ALL control flow —
// exec-path selection, batching, the raw-data and index-fallback skeletons,
// cacheability — while each kind's data plane ("approximate vs exact") stays in
// its probe policy: SplitBlockBloomFilterView for MBF1 blobs,
// RoaringMembership for MRB1 bitmaps, ValueSet for MVS1 sets. The bloom and
// roaring aliases below keep the historical class names, so the factory and
// logs are unchanged.
//
// Semantics pinned here (do not fork per kind without a design-doc reason):
//   * Upstream-excluded candidates (bitmap_input) are checked FIRST on the
//     raw-data path and keep their initial (false, valid) even when the
//     field value is NULL, mirroring the framework's index-path helpers —
//     so raw and index-only load states return bit-identical columns. This
//     is the contract master pins for bloom and roaring alike (see
//     BitmapInputPrunesByCandidatePosition,
//     ScalarBitmapInputLeavesExcludedNullCandidatesUntouched). A probed
//     NULL row never matches, under either polarity: res = valid = false.
//     The exception is a value set that looks its values up in an index: like
//     a TermExpr it returns the result for every row, excluded or not.
//   * The index-only fallback routes through the WithMask reverse-lookup
//     helpers; an empty mask degenerates to the unmasked behavior, so one
//     code path serves both.
//   * JSON probing exists only where the policy supports it (bloom kind).
//
// Index selection runs on the index contract, not on a concrete index class:
// the reverse-lookup fallback asks for a typed value-lookup reader
// (RequiredReader::ValueLookup) and additionally requires the selected
// inventory entry to advertise caps.cheap_value_lookup, which is where the
// "a BITMAP index without its offset cache is O(cardinality) per row"
// exclusion now lives.

#include <algorithm>
#include <array>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <type_traits>
#include <utility>
#include <vector>

#include "common/EasyAssert.h"
#include "common/RoaringMembership.h"
#include "common/Types_fwd.h"
#include "common/ValueSet.h"
#include "common/Vector.h"
#include "exec/expression/BloomFilterExpr.h"
#include "exec/expression/EvalCtx.h"
#include "exec/expression/Expr.h"
#include "expr/ITypeExpr.h"
#include "index/Families.h"
#include "segcore/SegmentInterface.h"

namespace milvus {
namespace exec {

// Probe policy for the approximate bloom kind: zero-copy SBBF view over the
// logical node's MBF1 blob, gated by the blob's declared value domains.
struct BloomMembershipProbe {
    static constexpr const char* kKindName = "membership_match(type=bloom)";
    static constexpr bool kSupportsVarChar = true;
    // JSON probes the value at the column's nested path per row, hashing by
    // the value's runtime type (strictly typed; see ExecVisitorImplJson).
    static constexpr bool kSupportsJson = true;

    SplitBlockBloomFilterView filter;

    // Envelope parsed and validated exactly once per physical expr; throws
    // SegcoreError{ExprInvalid} on malformed blobs. The view aliases
    // *expr.filter_blob_, owned by the logical node held via shared_ptr.
    explicit BloomMembershipProbe(const milvus::expr::BloomFilterExpr& expr)
        : filter(SplitBlockBloomFilterView::Parse(*expr.filter_blob_)) {
    }

    template <typename T>
    bool
    operator()(const T& v) const {
        return filter.TestScalar(v);
    }

    // JSON probes hash by the stored value's runtime type.
    bool
    TestBytesValue(const void* data, size_t len) const {
        return filter.TestBytes(data, len);
    }

    bool
    TestInt64Value(int64_t v) const {
        return filter.TestInt64(v);
    }
};

// Probe policy for the exact roaring kind: the bitmap was decoded once per
// plan (milvus::expr::RoaringFilterExpr) and shared by every per-segment
// physical expression.
struct RoaringMembershipProbe {
    static constexpr const char* kKindName = "membership_match(type=roaring)";
    static constexpr bool kSupportsVarChar = false;
    static constexpr bool kSupportsJson = false;

    // Declared in namespace milvus (not milvus::expr).
    const RoaringMembership* membership;

    explicit RoaringMembershipProbe(const milvus::expr::RoaringFilterExpr& expr)
        : membership(expr.membership_.get()) {
        AssertInfo(membership != nullptr,
                   "membership_match(type=roaring) physical expression "
                   "requires membership");
    }

    template <typename T>
    bool
    operator()(const T& v) const {
        // Widen through int64_t so a narrow signed value keeps its
        // two's-complement key: INT8(-1) must probe 0xffffffffffffffff,
        // which is where the client's builder put it.
        return membership->Contains(static_cast<int64_t>(v));
    }
};

// Probe policy for an exact set that still holds its values. Unlike the two
// filters above it can hand them to a scalar index, so it is not limited to
// probing row by row.
struct ValueSetProbe {
    static constexpr const char* kKindName = "value set";
    static constexpr bool kSupportsVarChar = true;
    static constexpr bool kSupportsJson = false;

    const ValueSet* set;
    // Without a hash table rows are looked up in the sorted values.
    const ValueSet::Int64Table* ints{nullptr};
    const ValueSet::StringTable* strings{nullptr};

    explicit ValueSetProbe(const milvus::expr::ValueSetExpr& expr)
        : set(expr.values_.get()) {
    }

    // Must run before each batch of row probes, with the number of rows to test in it
    // and an estimate for the batches after it.
    void
    PrepareRowProbe(size_t rows, size_t later) {
        if (ints != nullptr || strings != nullptr) {
            return;
        }
        if (set->type() == ValueSet::Type::Int64) {
            ints = set->Int64Hash(rows, later);
        } else {
            strings = set->StringHash(rows, later);
        }
    }

    template <typename T>
    bool
    operator()(const T& v) const {
        if constexpr (std::is_integral_v<T>) {
            return Contains(ints, set->ints(), static_cast<int64_t>(v));
        } else {
            return Contains(strings, set->strings(), std::string_view(v));
        }
    }

    template <typename Table, typename Range, typename Value>
    static bool
    Contains(const Table* table, const Range& values, const Value& value) {
        return table != nullptr
                   ? table->contains(value)
                   : std::binary_search(values.begin(), values.end(), value);
    }

    // The values in the column type T, ascending. The expression holds none that T
    // cannot represent.
    template <typename T>
    decltype(auto)
    Values() const {
        if constexpr (std::is_same_v<T, std::string_view>) {
            return set->strings();
        } else if constexpr (std::is_same_v<T, int64_t>) {
            return (set->ints());
        } else {
            return std::vector<T>(set->ints().begin(), set->ints().end());
        }
    }
};

template <typename LogicalExpr, typename ProbePolicy>
class PhyMembershipFilterExpr : public SegmentExpr {
    static constexpr bool kHoldsValues =
        std::is_same_v<ProbePolicy, ValueSetProbe>;

    static bool
    IsEmptyValueSet(const LogicalExpr& expr) {
        if constexpr (kHoldsValues) {
            return expr.values_->size() == 0;
        }
        return false;
    }

 public:
    PhyMembershipFilterExpr(
        std::vector<std::shared_ptr<Expr>> input,
        const std::shared_ptr<const LogicalExpr>& expr,
        const std::string& name,
        milvus::OpContext* op_ctx,
        const segcore::SegmentInternalInterface* segment,
        int64_t active_count,
        int64_t batch_size,
        int32_t consistency_level,
        const segcore::SegmentReadSnapshot* snapshot = nullptr)
        : SegmentExpr(std::move(input),
                      name,
                      op_ctx,
                      segment,
                      expr->column_.field_id_,
                      expr->column_.nested_path_,
                      DataType::NONE,
                      active_count,
                      batch_size,
                      consistency_level,
                      false,
                      false,
                      {},
                      snapshot,
                      /*defer_scan_init=*/IsEmptyValueSet(*expr)),
          expr_(expr),
          probe_(*expr) {
        switch (expr_->column_.data_type_) {
            case DataType::INT8:
            case DataType::INT16:
            case DataType::INT32:
            case DataType::INT64:
                break;
            case DataType::VARCHAR:
                if constexpr (!ProbePolicy::kSupportsVarChar) {
                    ThrowInfo(ExprInvalid,
                              "{} does not support field data type: {}",
                              ProbePolicy::kKindName,
                              expr_->column_.data_type_);
                }
                break;
            case DataType::JSON:
                if constexpr (!ProbePolicy::kSupportsJson) {
                    ThrowInfo(ExprInvalid,
                              "{} does not support field data type: {}",
                              ProbePolicy::kKindName,
                              expr_->column_.data_type_);
                }
                break;
            default:
                ThrowInfo(ExprInvalid,
                          "{} does not support field data type: {}",
                          ProbePolicy::kKindName,
                          expr_->column_.data_type_);
        }
    }

    void
    Eval(EvalCtx& context, VectorPtr& result) override;

    // Raw data is a designed path even if the field has an index, so passing an
    // index over is not reported as declining it.
    bool
    ReportsIndexDecline() const override {
        return false;
    }

    // Prefer the raw-data probe. Only when raw field data is absent (a sealed
    // index-only field) fall back to the scalar index's reverse-lookup so the
    // probe still runs; otherwise a forced RawData scan over zero chunks would
    // assert. Bloom and roaring filters cannot be pushed into a scalar index,
    // so for them the index only recovers values on the index-only fallback. A
    // value set can be, and has its own rule.
    void
    DetermineExecPath() override {
        if constexpr (kHoldsValues) {
            const auto values = static_cast<int64_t>(probe_.set->size());
            if (values == 0) {
                // No row matches. Under NOT a nullable column still needs
                // its validity bits so NULL does not become a match.
                if (CanUseSkipFilter(is_nullable_, null_rejecting_)) {
                    exec_path_ = ExprExecPath::Constant;
                    return;
                }
                InitDataScanResources();
            }
            const bool in_memory = RawColumnInMemory();
            // With a resident column, use the measured cutoff for STL_SORT
            // (design doc 20261222). Otherwise avoid loading the column.
            if ((values <= active_count_ / 4 || !in_memory) &&
                SelectPredicateIndex(index::families::kSort)) {
                return;
            }
            // The other indexes take longer per value and lose to a scan far
            // earlier. So a column in memory is scanned.
            if (in_memory) {
                return;
            }
            // Like the sorted index, MARISA holds the values of the column, so
            // the loader may have left the column out of memory. Do not read it
            // in, however many values there are.
            if (SelectPredicateIndex(index::families::kMarisa)) {
                return;
            }
            // With any other index all but a small set takes longer to look up
            // than the column to read in and scan.
            if (values <= active_count_ / 32 || !has_data_rows_at_init_) {
                SelectPredicateIndex({});
            }
            return;
        }
        if (has_field_data_at_init_) {
            exec_path_ = ExprExecPath::RawData;
            return;
        }
        const auto dt = expr_->column_.data_type_;
        const bool supported_type =
            dt == DataType::INT8 || dt == DataType::INT16 ||
            dt == DataType::INT32 || dt == DataType::INT64 ||
            (dt == DataType::VARCHAR && ProbePolicy::kSupportsVarChar);
        if (!supported_type) {
            exec_path_ = ExprExecPath::RawData;
            return;
        }
        // No raw data: select an index that exposes typed stored values with a
        // cheap (non-O(cardinality)) per-row reverse lookup before pinning.
        auto req = MakeIndexRequirement(RequiredReader::ValueLookup);
        req.value_type = dt;
        // No raw data and no usable index: SelectAndCreateIndexReader leaves
        // exec_path_ on RawData; ExecVisitorImpl detects this and throws a
        // clear SegcoreError instead of asserting.
        SelectAndCreateIndexReader(req);
    }

    bool
    IsSource() const override {
        return true;
    }

    // On the index-only fallback the probe runs per row through the
    // value-lookup reader. The base class treats any non-RawData path as
    // "execute all at once", which would size the batch to the whole segment
    // and materialize an active_count-wide OffsetVector (~400MiB for 100M rows)
    // in a single pass. Force batched execution so the reverse-lookup path
    // stays bounded to batch_size, like MatchExpr. A value set's index path is
    // no reverse-lookup and yields the whole segment's result anyway. A
    // constant result also needs no per-row lookup.
    bool
    CanExecuteAllAtOnce() const override {
        if constexpr (kHoldsValues) {
            return SegmentExpr::CanExecuteAllAtOnce();
        }
        return false;
    }

    // Exclude membership filters from the FilterBitsNode result cache. The
    // cache key derives from ToString(), a slim summary that CANNOT distinguish
    // two distinct blobs of equal size — caching would let one query reuse
    // another's filter and return wrong rows. Non-cacheability propagates up:
    // any predicate containing a membership filter is not cached. Keeping
    // ToString slim is then safe, and avoids ever hashing/dumping an
    // up-to-tens-of-MiB blob.
    bool
    IsCacheable() const override {
        return false;
    }

    std::string
    ToString() const override {
        return expr_->ToString();
    }

    std::optional<milvus::expr::ColumnInfo>
    GetColumnInfo() const override {
        return expr_->column_;
    }

 private:
    template <typename T>
    VectorPtr
    ExecVisitorImpl(EvalCtx& context);

    // Index path: recover each value from the selected index's typed
    // value-lookup reader and probe it exactly as the raw-data path would,
    // reusing the framework's mask-aware reverse-lookup helper.
    template <typename T>
    VectorPtr
    ExecVisitorImplForIndex(EvalCtx& context);

    // Whether a scan can run without reading the raw column in. Other queries
    // may have read parts of it, so ask about rows from all over the segment.
    bool
    RawColumnInMemory() const {
        if (!has_data_rows_at_init_) {
            return false;
        }
        const auto column = CaptureDataScanResources().first;
        std::array<int64_t, 64> rows;
        for (size_t i = 0; i < rows.size(); ++i) {
            rows[i] = (active_count_ - 1) * i / (rows.size() - 1);
        }
        return column != nullptr &&
               column->CellsLoaded(rows.data(), rows.size());
    }

    // Select an index of the given family, or of any if empty, to look the
    // values up in.
    bool
    SelectPredicateIndex(std::string_view family) {
        const auto type = expr_->column_.data_type_;
        if (segment_->PreferRawColumnForValueLookup(
                field_id_, type, snapshot_)) {
            return false;
        }
        auto req = MakeIndexRequirement(RequiredReader::Predicate);
        req.value_type = type;
        req.accepts_candidates = false;
        req.family = family;
        return SelectAndCreateIndexReader(req);
    }

    // Look the values up in the selected index and return this batch of the
    // segment-wide result.
    template <typename T>
    VectorPtr
    ExecPredicateIndex(EvalCtx& context);

    // Probe a JSON field at the column's nested path, hashing each value by
    // its runtime type. Data-path only: no scalar index offers a per-row
    // reverse lookup for JSON paths, so DetermineExecPath() never commits to
    // ScalarIndex for JSON.
    // Instantiated only for policies with kSupportsJson: as a member template
    // it is never implicitly instantiated when its call site was discarded,
    // nor by the class's explicit instantiations.
    template <typename Dummy = void>
    VectorPtr
    ExecVisitorImplJson(EvalCtx& context);

 private:
    std::shared_ptr<const LogicalExpr> expr_;
    ProbePolicy probe_;
};

// The bloom and roaring kinds keep their historical class names: the factory
// (Expr.cpp) and every log line keep working unchanged.
using PhyBloomFilterExpr =
    PhyMembershipFilterExpr<milvus::expr::BloomFilterExpr,
                            BloomMembershipProbe>;
using PhyRoaringFilterExpr =
    PhyMembershipFilterExpr<milvus::expr::RoaringFilterExpr,
                            RoaringMembershipProbe>;
using PhyValueSetExpr =
    PhyMembershipFilterExpr<milvus::expr::ValueSetExpr, ValueSetProbe>;

}  // namespace exec
}  // namespace milvus
