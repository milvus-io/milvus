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

#include <gtest/gtest.h>

#include <algorithm>
#include <atomic>
#include <cstdint>
#include <functional>
#include <memory>
#include <numeric>
#include <optional>
#include <set>
#include <string>
#include <vector>

#include "common/Common.h"
#include "common/Consts.h"
#include "exec/QueryContext.h"
#include "exec/expression/EvalCtx.h"
#include "exec/expression/Expr.h"
#include "index/ScalarIndexSort.h"

namespace milvus::test {

struct ExprBatchEvalResult {
    std::vector<int64_t> batch_sizes;
    ColumnVectorPtr result;
};

class ExprBatchSizeGuard {
 public:
    explicit ExprBatchSizeGuard(int64_t batch_size)
        : old_batch_size_(EXEC_EVAL_EXPR_BATCH_SIZE.exchange(batch_size)) {
    }

    ~ExprBatchSizeGuard() {
        EXEC_EVAL_EXPR_BATCH_SIZE.store(old_batch_size_);
    }

 private:
    int64_t old_batch_size_;
};

// Selects driver prefetch for the lifetime of the guard. Its default is off;
// tests whose subject is driver prefetch select it explicitly.
class DriverPrefetchGuard {
 public:
    explicit DriverPrefetchGuard(bool enabled)
        : old_(ENABLE_DRIVER_PREFETCH.load()) {
        SetDefaultDriverPrefetchEnable(enabled);
    }

    ~DriverPrefetchGuard() {
        SetDefaultDriverPrefetchEnable(old_);
    }

 private:
    bool old_;
};

inline ExprBatchEvalResult
EvalExprInBatches(const expr::TypedExprPtr& logical_expr,
                  const segcore::SegmentInternalInterface* segment,
                  int64_t active_count) {
    auto query_context = std::make_shared<exec::QueryContext>(
        DEAFULT_QUERY_ID, segment, active_count, MAX_TIMESTAMP);
    query_context->set_read_snapshot(segment->CaptureReadSnapshot());
    exec::ExecContext exec_context(query_context.get());
    auto compiled =
        exec::CompileExpressions({logical_expr}, &exec_context, {}, false);
    AssertInfo(compiled.size() == 1,
               "expected one compiled expression, got {}",
               compiled.size());

    exec::EvalCtx eval_context(&exec_context);
    ExprBatchEvalResult evaluation;
    TargetBitmap combined_result;
    TargetBitmap combined_validity;
    int64_t processed_rows = 0;
    while (processed_rows < active_count) {
        VectorPtr result;
        compiled[0]->Eval(eval_context, result);
        AssertInfo(result != nullptr,
                   "expression evaluation stopped after {} of {} rows",
                   processed_rows,
                   active_count);
        auto column = std::dynamic_pointer_cast<ColumnVector>(result);
        AssertInfo(column != nullptr && column->IsBitmap(),
                   "expected bitmap column result");
        const auto batch_size = column->size();
        AssertInfo(
            batch_size > 0 && processed_rows + batch_size <= active_count,
            "invalid expression batch size {} after {} of {} rows",
            batch_size,
            processed_rows,
            active_count);
        evaluation.batch_sizes.push_back(batch_size);
        combined_result.append(
            TargetBitmapView(column->GetRawData(), batch_size));
        combined_validity.append(
            TargetBitmapView(column->GetValidRawData(), batch_size));
        processed_rows += batch_size;
    }
    evaluation.result = std::make_shared<ColumnVector>(
        std::move(combined_result), std::move(combined_validity));
    return evaluation;
}

// Evaluates logical_expr with `mask` as its bitmap_input. Without offsets the
// mask covers rows [0, active_count) and is installed one batch at a time; with
// offsets it covers the offset positions of a single evaluation. An empty mask
// leaves bitmap_input unset.
inline ColumnVectorPtr
EvalExprWithBitmapInput(const expr::TypedExprPtr& logical_expr,
                        const segcore::SegmentInternalInterface* segment,
                        int64_t active_count,
                        const TargetBitmap& mask,
                        exec::OffsetVector* offsets = nullptr) {
    auto query_context = std::make_shared<exec::QueryContext>(
        DEAFULT_QUERY_ID, segment, active_count, MAX_TIMESTAMP);
    query_context->set_read_snapshot(segment->CaptureReadSnapshot());
    exec::ExecContext exec_context(query_context.get());
    auto compiled =
        exec::CompileExpressions({logical_expr}, &exec_context, {}, false);
    AssertInfo(compiled.size() == 1,
               "expected one compiled expression, got {}",
               compiled.size());

    const int64_t total = offsets != nullptr
                              ? static_cast<int64_t>(offsets->size())
                              : active_count;
    AssertInfo(mask.empty() || static_cast<int64_t>(mask.size()) == total,
               "mask size {} does not match {} evaluated positions",
               mask.size(),
               total);
    const int64_t batch_size =
        offsets != nullptr ? total : EXEC_EVAL_EXPR_BATCH_SIZE.load();
    exec::EvalCtx eval_context(&exec_context, offsets);
    TargetBitmap combined_result;
    TargetBitmap combined_validity;
    int64_t processed = 0;
    while (processed < total) {
        const auto size = std::min(batch_size, total - processed);
        if (!mask.empty()) {
            TargetBitmap batch_mask;
            batch_mask.append(mask, processed, size);
            eval_context.set_bitmap_input(std::move(batch_mask));
        }
        VectorPtr result;
        compiled[0]->Eval(eval_context, result);
        auto column = std::dynamic_pointer_cast<ColumnVector>(result);
        AssertInfo(column != nullptr && column->IsBitmap() &&
                       static_cast<int64_t>(column->size()) == size,
                   "expected a bitmap result of {} rows after {} of {}",
                   size,
                   processed,
                   total);
        combined_result.append(TargetBitmapView(column->GetRawData(), size));
        combined_validity.append(
            TargetBitmapView(column->GetValidRawData(), size));
        processed += size;
    }
    return std::make_shared<ColumnVector>(std::move(combined_result),
                                          std::move(combined_validity));
}

// "1011" -> a mask that selects positions 0, 2 and 3.
inline TargetBitmap
BitmapFromString(const std::string& bits) {
    TargetBitmap mask(bits.size(), false);
    for (size_t i = 0; i < bits.size(); ++i) {
        mask[i] = bits[i] == '1';
    }
    return mask;
}

// Compares an evaluation under bitmap_input `mask` with the unmasked one. A
// selected position must match it in result and validity, and the selected
// positions must include a TRUE and a FALSE result. With `excluded_skipped`, an
// excluded position of a non-NULL row must keep the initial FALSE result.
// rows[i] is the segment row (or element) of position i.
inline void
ExpectSelectedMatchUnmasked(const ColumnVectorPtr& masked,
                            const ColumnVectorPtr& unmasked,
                            const TargetBitmap& mask,
                            const std::vector<int32_t>& rows,
                            const std::function<bool(int32_t)>& is_null_row,
                            bool excluded_skipped = true) {
    const auto count = static_cast<int64_t>(rows.size());
    ASSERT_EQ(masked->size(), count);
    ASSERT_EQ(unmasked->size(), count);
    ASSERT_EQ(mask.size(), rows.size());
    TargetBitmapView bits(masked->GetRawData(), rows.size());
    TargetBitmapView valid(masked->GetValidRawData(), rows.size());
    TargetBitmapView expected_bits(unmasked->GetRawData(), rows.size());
    TargetBitmapView expected_valid(unmasked->GetValidRawData(), rows.size());
    bool selected_true = false;
    bool selected_false = false;
    for (size_t i = 0; i < rows.size(); ++i) {
        if (mask[i]) {
            EXPECT_EQ(bits[i], expected_bits[i])
                << "position " << i << " row " << rows[i];
            EXPECT_EQ(valid[i], expected_valid[i])
                << "position " << i << " row " << rows[i];
            selected_true |= expected_valid[i] && expected_bits[i];
            selected_false |= expected_valid[i] && !expected_bits[i];
        } else if (excluded_skipped && !is_null_row(rows[i])) {
            EXPECT_FALSE(bits[i]) << "position " << i << " row " << rows[i];
            EXPECT_TRUE(valid[i]) << "position " << i << " row " << rows[i];
        }
    }
    if (!mask.none()) {
        EXPECT_TRUE(selected_true && selected_false)
            << "selected positions do not cover both TRUE and FALSE";
    }
}

// Layout shared by the bitmap_input tests: kRows rows evaluated in batches of
// kBatch, so the last batch is short. No mask selects a poison row; the
// poisoned data holds a value there whose evaluation throws or is NULL.
namespace masked_layout {
inline constexpr int64_t kRows = 18;
inline constexpr int64_t kBatch = 4;
inline const std::set<int32_t> kNullRows{2, 5, 10, 13};
inline const std::set<int32_t> kPoisonRows{6, 9, 15, 17};
// One group per batch: all ones, partial, none, partial, short partial.
inline const std::string kRowMask =
    "1111"
    "1001"
    "0000"
    "0110"
    "10";
// Unsorted, with duplicates; row 3 is excluded at one position and selected
// at the next.
inline const std::vector<int32_t> kOffsets{
    7, 6, 15, 7, 2, 3, 3, 16, 5, 17, 0, 13, 1};
inline const std::string kOffsetMask = "1001101100111";

inline bool
IsNullRow(int32_t row) {
    return kNullRows.count(row) != 0;
}

inline std::vector<int32_t>
AllRows() {
    std::vector<int32_t> rows(kRows);
    std::iota(rows.begin(), rows.end(), 0);
    return rows;
}
}  // namespace masked_layout

// An int64 sort index that counts its value lookups in `lookups`, if given.
class CountingSortIndex : public index::ScalarIndexSort<int64_t> {
 public:
    explicit CountingSortIndex(std::atomic<int64_t>* lookups)
        : lookups_(lookups) {
    }

    std::optional<int64_t>
    Reverse_Lookup(size_t offset) const override {
        Count();
        return index::ScalarIndexSort<int64_t>::Reverse_Lookup(offset);
    }

    bool
    Reverse_Lookup(size_t offset, int64_t& output) const override {
        Count();
        return index::ScalarIndexSort<int64_t>::Reverse_Lookup(offset, output);
    }

 private:
    void
    Count() const {
        if (lookups_ != nullptr) {
            lookups_->fetch_add(1);
        }
    }

    std::atomic<int64_t>* lookups_;
};

// Offset-mode bitmap_input checks over masked_layout: the partial mask, an
// all-ones mask over the offsets without poison rows, and a mask that selects
// nothing. `lookups`, when given, counts the value lookups of `poisoned`. With
// `poison_throws`, an unmasked evaluation of `poisoned` must throw.
inline void
ExpectOffsetBitmapInput(const expr::TypedExprPtr& logical_expr,
                        const segcore::SegmentInternalInterface* clean,
                        const segcore::SegmentInternalInterface* poisoned,
                        int64_t active_count,
                        std::atomic<int64_t>* lookups,
                        const std::function<bool(int32_t)>& is_null_row,
                        bool poison_throws) {
    using namespace masked_layout;
    const auto reset_lookups = [lookups] {
        if (lookups != nullptr) {
            lookups->store(0);
        }
    };
    const auto expect_lookups = [lookups](size_t expected) {
        if (lookups != nullptr) {
            EXPECT_EQ(lookups->load(), static_cast<int64_t>(expected));
        }
    };

    exec::OffsetVector offsets(kOffsets.begin(), kOffsets.end());
    if (poison_throws) {
        EXPECT_THROW(EvalExprWithBitmapInput(
                         logical_expr, poisoned, active_count, {}, &offsets),
                     SegcoreError);
    }
    auto unmasked = EvalExprWithBitmapInput(
        logical_expr, clean, active_count, {}, &offsets);

    const auto mask = BitmapFromString(kOffsetMask);
    reset_lookups();
    auto masked = EvalExprWithBitmapInput(
        logical_expr, poisoned, active_count, mask, &offsets);
    expect_lookups(mask.count());
    ExpectSelectedMatchUnmasked(masked, unmasked, mask, kOffsets, is_null_row);

    std::vector<int32_t> clean_rows;
    for (auto row : kOffsets) {
        if (kPoisonRows.count(row) == 0) {
            clean_rows.push_back(row);
        }
    }
    exec::OffsetVector clean_offsets(clean_rows.begin(), clean_rows.end());
    const TargetBitmap all_ones(clean_rows.size(), true);
    reset_lookups();
    auto all_selected = EvalExprWithBitmapInput(
        logical_expr, poisoned, active_count, all_ones, &clean_offsets);
    expect_lookups(clean_rows.size());
    ExpectSelectedMatchUnmasked(
        all_selected,
        EvalExprWithBitmapInput(
            logical_expr, clean, active_count, {}, &clean_offsets),
        all_ones,
        clean_rows,
        is_null_row);

    const TargetBitmap none(kOffsets.size(), false);
    reset_lookups();
    auto none_selected = EvalExprWithBitmapInput(
        logical_expr, poisoned, active_count, none, &offsets);
    expect_lookups(0);
    ExpectSelectedMatchUnmasked(
        none_selected, unmasked, none, kOffsets, is_null_row);
}

// Sequential bitmap_input check over masked_layout; the caller sets the batch
// size to masked_layout::kBatch. With `poison_throws`, an unmasked evaluation
// of `poisoned` must throw.
inline void
ExpectSequentialBitmapInput(const expr::TypedExprPtr& logical_expr,
                            const segcore::SegmentInternalInterface* clean,
                            const segcore::SegmentInternalInterface* poisoned,
                            const std::function<bool(int32_t)>& is_null_row,
                            bool poison_throws) {
    using namespace masked_layout;
    AssertInfo(EXEC_EVAL_EXPR_BATCH_SIZE.load() == kBatch,
               "sequential bitmap_input checks need batch size {}",
               kBatch);
    if (poison_throws) {
        EXPECT_THROW(EvalExprWithBitmapInput(logical_expr, poisoned, kRows, {}),
                     SegcoreError);
    }
    const auto mask = BitmapFromString(kRowMask);
    auto masked = EvalExprWithBitmapInput(logical_expr, poisoned, kRows, mask);
    auto unmasked = EvalExprWithBitmapInput(logical_expr, clean, kRows, {});
    ExpectSelectedMatchUnmasked(masked, unmasked, mask, AllRows(), is_null_row);
}

inline std::vector<int64_t>
EvalExprBatchSizes(const expr::TypedExprPtr& logical_expr,
                   const segcore::SegmentInternalInterface* segment,
                   int64_t active_count) {
    return EvalExprInBatches(logical_expr, segment, active_count).batch_sizes;
}

inline bool
CanExprExecuteAllAtOnce(const expr::TypedExprPtr& logical_expr,
                        const segcore::SegmentInternalInterface* segment,
                        int64_t active_count) {
    auto query_context = std::make_shared<exec::QueryContext>(
        DEAFULT_QUERY_ID, segment, active_count, MAX_TIMESTAMP);
    exec::ExecContext exec_context(query_context.get());
    auto compiled =
        exec::CompileExpressions({logical_expr}, &exec_context, {}, false);
    AssertInfo(compiled.size() == 1,
               "expected one compiled expression, got {}",
               compiled.size());
    return compiled[0]->CanExecuteAllAtOnce();
}

}  // namespace milvus::test
