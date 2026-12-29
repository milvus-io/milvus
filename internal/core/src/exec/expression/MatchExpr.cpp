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

#include "MatchExpr.h"

#include <algorithm>
#include <cstddef>

#include "bitset/bitset.h"
#include "common/StructElementOffsets.h"
#include "common/EasyAssert.h"
#include "common/FieldMeta.h"
#include "common/Schema.h"
#include "common/Tracer.h"
#include "common/Types.h"
#include "common/TypesPlanPb.h"
#include "exec/expression/ActiveRows.h"
#include "exec/expression/EvalCtx.h"
#include "exec/expression/GISFunctionFilterExpr.h"
#include "exec/expression/RawExprCacheAdapter.h"
#include "exec/expression/UnaryExpr.h"
#include "exec/expression/Utils.h"
#include "folly/FBVector.h"

namespace milvus {
namespace exec {

using MatchType = milvus::expr::MatchType;

bool
PhyMatchFilterExpr::HasTextPredicate(const expr::TypedExprPtr& predicate) {
    if (!predicate) {
        return false;
    }
    if (auto* unary =
            dynamic_cast<const expr::UnaryRangeFilterExpr*>(predicate.get())) {
        return IsTextIndexOpType(unary->op_type_);
    }
    const auto& inputs = predicate->inputs();
    return std::any_of(inputs.begin(), inputs.end(), HasTextPredicate);
}

// Core matching logic for a single row's elements
// Returns true if the row matches the condition
//
// Word-wise implementation: the row's element bits are consumed in 64-bit
// chunks (bitmap word width) instead of bit by bit. An UNKNOWN element (valid
// bit 0) counts as a miss: it adds no hit, and MatchAll requires every element
// to be a hit (vacuously true for an empty row).
template <MatchType match_type, bool all_valid>
bool
MatchSingleRow(int64_t bitset_start,
               int64_t row_elem_count,
               const TargetBitmapView& match_bitset,
               const TargetBitmapView& valid_bitset,
               int64_t threshold) {
    using word_t = TargetBitmapView::policy_type::data_type;
    constexpr int64_t kWordBits = static_cast<int64_t>(8 * sizeof(word_t));

    int64_t hit_count = 0;

    for (int64_t done = 0; done < row_elem_count; done += kWordBits) {
        const size_t n =
            static_cast<size_t>(std::min(kWordBits, row_elem_count - done));
        const size_t pos = static_cast<size_t>(bitset_start + done);
        word_t m = match_bitset.read(pos, n);
        if constexpr (!all_valid) {
            m &= valid_bitset.read(pos, n);
        }
        if constexpr (match_type == MatchType::MatchAll) {
            const word_t full = (n == static_cast<size_t>(kWordBits))
                                    ? ~word_t(0)
                                    : ((word_t(1) << n) - 1);
            if (m != full) {
                return false;
            }
            continue;
        }
        if constexpr (match_type == MatchType::MatchAny) {
            if (m != 0) {
                return true;
            }
        } else if constexpr (match_type == MatchType::MatchLeast) {
            hit_count += __builtin_popcountll(m);
            if (hit_count >= threshold) {
                return true;
            }
        } else if constexpr (match_type == MatchType::MatchMost ||
                             match_type == MatchType::MatchExact) {
            hit_count += __builtin_popcountll(m);
            if (hit_count > threshold) {
                return false;
            }
        }
    }

    // Final match decision
    if constexpr (match_type == MatchType::MatchAny) {
        return false;
    } else if constexpr (match_type == MatchType::MatchAll) {
        // Every element matched; empty array returns true
        // (vacuous truth).
        return true;
    } else if constexpr (match_type == MatchType::MatchLeast) {
        return hit_count >= threshold;
    } else if constexpr (match_type == MatchType::MatchMost) {
        return hit_count <= threshold;
    } else if constexpr (match_type == MatchType::MatchExact) {
        return hit_count == threshold;
    }
    return false;
}

bool
MatchHitCount(MatchType match_type,
              int64_t threshold,
              int64_t hits,
              int64_t elements) {
    switch (match_type) {
        case MatchType::MatchAny:
            return hits > 0;
        case MatchType::MatchAll:
            return hits == elements;
        case MatchType::MatchLeast:
            return hits >= threshold;
        case MatchType::MatchMost:
            return hits <= threshold;
        case MatchType::MatchExact:
            return hits == threshold;
        default:
            ThrowInfo(UnexpectedError,
                      "Unsupported match type: {}",
                      static_cast<int>(match_type));
    }
    return false;
}

bool
IsMatchCountUndetermined(MatchType match_type,
                         int64_t threshold,
                         int64_t hits,
                         int64_t unknowns,
                         int64_t elements) {
    if (unknowns == 0) {
        return false;
    }
    switch (match_type) {
        case MatchType::MatchAny:
            return hits == 0;
        case MatchType::MatchAll:
            return hits < elements && hits + unknowns == elements;
        case MatchType::MatchLeast:
            return hits < threshold && hits + unknowns >= threshold;
        case MatchType::MatchMost:
            return hits <= threshold && hits + unknowns > threshold;
        case MatchType::MatchExact:
            return hits <= threshold && hits + unknowns >= threshold;
        default:
            ThrowInfo(UnexpectedError,
                      "Unsupported match type: {}",
                      static_cast<int>(match_type));
    }
    return false;
}

void
CountRowHitsAndUnknowns(int64_t bitset_start,
                        int64_t row_elem_count,
                        const TargetBitmapView& match_bitset,
                        const TargetBitmapView& valid_bitset,
                        int64_t& hits,
                        int64_t& unknowns) {
    using word_t = TargetBitmapView::policy_type::data_type;
    constexpr int64_t kWordBits = static_cast<int64_t>(8 * sizeof(word_t));

    hits = 0;
    unknowns = 0;
    for (int64_t done = 0; done < row_elem_count; done += kWordBits) {
        const size_t n =
            static_cast<size_t>(std::min(kWordBits, row_elem_count - done));
        const size_t pos = static_cast<size_t>(bitset_start + done);
        const word_t full = (n == static_cast<size_t>(kWordBits))
                                ? ~word_t(0)
                                : ((word_t(1) << n) - 1);
        const word_t v = valid_bitset.read(pos, n) & full;
        const word_t m = match_bitset.read(pos, n) & v;
        const word_t u = (~v) & full;
        hits += __builtin_popcountll(m);
        unknowns += __builtin_popcountll(u);
    }
}

// One offset snapshot per batch: sequential batches retain their prefix
// table; explicit offset batches retain requested row ranges, including repeats.
struct MatchBatchOffsets {
    FixedVector<int32_t> starts;
    FixedVector<std::pair<int32_t, int32_t>> ranges;
};

// The rewriter encodes FALSE as NOT(AlwaysTrue). A constant child has no
// element column to supply its batch length; reduce its hit count directly.
static std::optional<bool>
ConstantMatchPredicate(const expr::TypedExprPtr& predicate) {
    if (dynamic_cast<const expr::AlwaysTrueExpr*>(predicate.get())) {
        return true;
    }
    auto* unary = dynamic_cast<const expr::LogicalUnaryExpr*>(predicate.get());
    if (unary &&
        unary->op_type_ == expr::LogicalUnaryExpr::OpType::LogicalNot &&
        dynamic_cast<const expr::AlwaysTrueExpr*>(unary->inputs()[0].get())) {
        return false;
    }
    return std::nullopt;
}

// Process contiguous rows [row_start, row_start + row_count)
template <MatchType match_type, bool all_valid>
void
ProcessContiguousRows(int64_t row_count,
                      int64_t row_start,
                      int64_t elem_start,
                      const MatchBatchOffsets& batch_offsets,
                      const IStructElementOffsets* struct_element_offsets,
                      const TargetBitmapView& match_bitset,
                      const TargetBitmapView& valid_bitset,
                      TargetBitmapView& result_bitset,
                      int64_t threshold) {
    if constexpr (match_type == MatchType::MatchAny && all_valid) {
        // Fast path: ANY-semantics reduction over contiguous rows. The match
        // bitmap covers exactly the element ranges of
        // [row_start, row_start + row_count) shifted by elem_start; jump
        // between set bits word-wise instead of walking rows element by
        // element.
        struct_element_offsets->ElementBitsetToRowBitsetAny(
            match_bitset, elem_start, row_start, result_bitset);
        return;
    }
    FixedVector<int32_t> copied_starts;
    const int32_t* row_elem_starts = batch_offsets.starts.data();
    if (batch_offsets.starts.empty()) {
        copied_starts.resize(row_count + 1);
        struct_element_offsets->CopyRowElementStarts(
            row_start, row_count, copied_starts.data());
        row_elem_starts = copied_starts.data();
    }
    for (int64_t i = 0; i < row_count; ++i) {
        int64_t bitset_start = row_elem_starts[i] - elem_start;
        int64_t row_elem_count = row_elem_starts[i + 1] - row_elem_starts[i];

        bool matched = MatchSingleRow<match_type, all_valid>(bitset_start,
                                                             row_elem_count,
                                                             match_bitset,
                                                             valid_bitset,
                                                             threshold);
        if (matched) {
            result_bitset[i] = true;
        }
    }
}

// Process non-contiguous rows specified by offset_input
template <MatchType match_type, bool all_valid>
void
ProcessOffsetRows(const MatchBatchOffsets& batch_offsets,
                  const OffsetVector* output_positions,
                  const TargetBitmapView& match_bitset,
                  const TargetBitmapView& valid_bitset,
                  TargetBitmapView& result_bitset,
                  int64_t threshold) {
    const auto row_count = output_positions != nullptr
                               ? output_positions->size()
                               : batch_offsets.ranges.size();
    int64_t elem_cursor = 0;
    for (size_t i = 0; i < row_count; ++i) {
        const auto position = output_positions ? (*output_positions)[i] : i;
        const int64_t row_elem_count =
            !batch_offsets.starts.empty() ? batch_offsets.starts[position + 1] -
                                                batch_offsets.starts[position]
                                          : batch_offsets.ranges[i].second -
                                                batch_offsets.ranges[i].first;

        if (MatchSingleRow<match_type, all_valid>(elem_cursor,
                                                  row_elem_count,
                                                  match_bitset,
                                                  valid_bitset,
                                                  threshold)) {
            result_bitset[position] = true;
        }
        elem_cursor += row_elem_count;
    }
}

template <MatchType match_type, bool all_valid>
void
DispatchMatchProcessing(bool use_offset_input,
                        int64_t row_count,
                        int64_t row_start,
                        int64_t elem_start,
                        const MatchBatchOffsets& batch_offsets,
                        const OffsetVector* output_positions,
                        const IStructElementOffsets* struct_element_offsets,
                        const TargetBitmapView& match_bitset,
                        const TargetBitmapView& valid_bitset,
                        TargetBitmapView& result_bitset,
                        int64_t threshold) {
    if (use_offset_input) {
        ProcessOffsetRows<match_type, all_valid>(batch_offsets,
                                                 output_positions,
                                                 match_bitset,
                                                 valid_bitset,
                                                 result_bitset,
                                                 threshold);
    } else {
        ProcessContiguousRows<match_type, all_valid>(row_count,
                                                     row_start,
                                                     elem_start,
                                                     batch_offsets,
                                                     struct_element_offsets,
                                                     match_bitset,
                                                     valid_bitset,
                                                     result_bitset,
                                                     threshold);
    }
}

void
MaskUndeterminedGrowingRows(MatchType match_type,
                            int64_t threshold,
                            int64_t covered,
                            bool use_offsets,
                            bool has_offset_input,
                            int64_t row_count,
                            int64_t row_start,
                            int64_t elem_start,
                            const MatchBatchOffsets& batch_offsets,
                            const OffsetVector* row_offsets,
                            const OffsetVector* output_positions,
                            bool has_candidates,
                            const TargetBitmapView& candidates,
                            const IStructElementOffsets* struct_element_offsets,
                            const TargetBitmapView& match_bitset,
                            const TargetBitmapView& match_valid_bitset,
                            TargetBitmapView& result_bitset,
                            TargetBitmapView& result_valid_view) {
    if (use_offsets) {
        const size_t n = output_positions != nullptr
                             ? output_positions->size()
                             : batch_offsets.ranges.size();
        int64_t elem_cursor = 0;
        for (size_t i = 0; i < n; ++i) {
            const auto position = output_positions ? (*output_positions)[i] : i;
            const int64_t row_elem_count =
                !batch_offsets.starts.empty()
                    ? batch_offsets.starts[position + 1] -
                          batch_offsets.starts[position]
                    : batch_offsets.ranges[i].second -
                          batch_offsets.ranges[i].first;
            const int64_t row_id =
                has_offset_input ? (*row_offsets)[i]
                                 : row_start + static_cast<int64_t>(position);
            if (row_id >= covered && result_valid_view[position] &&
                row_elem_count > 0) {
                int64_t hits = 0;
                int64_t unknowns = 0;
                CountRowHitsAndUnknowns(elem_cursor,
                                        row_elem_count,
                                        match_bitset,
                                        match_valid_bitset,
                                        hits,
                                        unknowns);
                if (IsMatchCountUndetermined(match_type,
                                             threshold,
                                             hits,
                                             unknowns,
                                             row_elem_count)) {
                    result_bitset[position] = false;
                    result_valid_view[position] = false;
                }
            }
            elem_cursor += row_elem_count;
        }
        return;
    }

    if (row_start + row_count <= covered) {
        return;
    }
    FixedVector<int32_t> copied_starts;
    const int32_t* row_elem_starts = batch_offsets.starts.data();
    if (batch_offsets.starts.empty()) {
        copied_starts.resize(row_count + 1);
        struct_element_offsets->CopyRowElementStarts(
            row_start, row_count, copied_starts.data());
        row_elem_starts = copied_starts.data();
    }
    const int64_t begin = std::max<int64_t>(0, covered - row_start);
    for (int64_t i = begin; i < row_count; ++i) {
        if (!result_valid_view[i] || (has_candidates && !candidates[i])) {
            continue;
        }
        const int64_t row_elem_count =
            row_elem_starts[i + 1] - row_elem_starts[i];
        if (row_elem_count <= 0) {
            continue;
        }
        int64_t hits = 0;
        int64_t unknowns = 0;
        CountRowHitsAndUnknowns(row_elem_starts[i] - elem_start,
                                row_elem_count,
                                match_bitset,
                                match_valid_bitset,
                                hits,
                                unknowns);
        if (IsMatchCountUndetermined(
                match_type, threshold, hits, unknowns, row_elem_count)) {
            result_bitset[i] = false;
            result_valid_view[i] = false;
        }
    }
}

namespace {

// True when evaluating `expr` can observe `EvalCtx::get_bitmap_input()` (or
// is a non-all-at-once leaf such as RawData / custom test leaf that benefits
// from empty-candidate batch skipping). Exact ScalarIndex / PkIndex /
// TextIndex / JsonStats / AlwaysTrue subtrees ignore `bitmap_input`, so
// per-batch `CopyRowElementStarts` + `RowBitsetToElementBitset` is wasted work
// for them.
bool
SubtreeConsumesBitmapInput(const ExprPtr& expr) {
    if (!expr) {
        return false;
    }
    if (auto adapter = std::dynamic_pointer_cast<RawExprCacheAdapter>(expr)) {
        return SubtreeConsumesBitmapInput(adapter->wrapped_expr());
    }
    if (!expr->IsSource()) {
        const auto& inputs = expr->GetInputsRef();
        if (inputs.empty()) {
            return !expr->CanExecuteAllAtOnce();
        }
        for (const auto& child : inputs) {
            if (SubtreeConsumesBitmapInput(child)) {
                return true;
            }
        }
        return false;
    }
    if (!expr->CanExecuteAllAtOnce()) {
        return true;
    }
    if (auto unary = std::dynamic_pointer_cast<PhyUnaryRangeFilterExpr>(expr)) {
        if (IsPatternMatchOpType(unary->GetLogicalExpr()->op_type_)) {
            return true;
        }
    }
    if (std::dynamic_pointer_cast<PhyGISFunctionFilterExpr>(expr) != nullptr) {
        return true;
    }
    for (const auto& child : expr->GetInputsRef()) {
        if (SubtreeConsumesBitmapInput(child)) {
            return true;
        }
    }
    return false;
}

}  // namespace

bool
PhyMatchFilterExpr::CanExecuteAllAtOnce() const {
    return !inputs_.empty() && inputs_[0] != nullptr &&
           inputs_[0]->CanExecuteAllAtOnce() &&
           !SubtreeConsumesBitmapInput(inputs_[0]);
}

void
PhyMatchFilterExpr::Eval(EvalCtx& context, VectorPtr& result) {
    tracer::AutoSpan span("PhyMatchFilterExpr::Eval", tracer::GetRootSpan());

    auto input = context.get_offset_input();
    SetHasOffsetInput(input != nullptr);

    auto schema = segment_->type() == SegmentType::Growing
                      ? segment_->get_schema_snapshot()
                      : context.get_exec_context()
                            ->get_query_context()
                            ->get_read_schema();
    const auto& field_meta =
        schema->GetFirstArrayFieldInStruct(expr_->get_struct_name());

    auto struct_element_offsets =
        snapshot_ ? snapshot_->GetStructElementOffsets(field_meta.get_id())
                  : segment_->GetStructElementOffsets(field_meta.get_id());
    AssertInfo(struct_element_offsets != nullptr,
               "Struct element offsets not available");

    const int64_t batch_rows =
        has_offset_input_ ? input->size()
                          : std::min(batch_size_, active_count_ - current_pos_);
    if (batch_rows <= 0) {
        result = nullptr;
        return;
    }

    const auto& candidates = context.get_bitmap_input();
    const bool has_candidates = !candidates.empty() && !candidates.all();
    if (auto constant = ConstantMatchPredicate(expr_->inputs()[0])) {
        const auto type = expr_->get_match_type();
        const auto threshold = expr_->get_count();
        // With zero hits, only ALL depends on length (vacuous truth).
        // With every element a hit, ALL is true at every length.
        const bool need_lengths = *constant ? type != MatchType::MatchAll
                                            : type == MatchType::MatchAll;
        TargetBitmap hits(batch_rows, false);
        if (need_lengths) {
            MatchBatchOffsets offsets;
            if (input) {
                offsets.ranges.resize(batch_rows);
                struct_element_offsets->CopyRowElementRanges(
                    input->data(), batch_rows, offsets.ranges.data());
            } else {
                offsets.starts.resize(batch_rows + 1);
                struct_element_offsets->CopyRowElementStarts(
                    current_pos_, batch_rows, offsets.starts.data());
            }
            for (int64_t i = 0; i < batch_rows; ++i) {
                const auto count =
                    input ? offsets.ranges[i].second - offsets.ranges[i].first
                          : offsets.starts[i + 1] - offsets.starts[i];
                hits[i] = MatchHitCount(
                    type, threshold, *constant ? count : 0, count);
            }
        } else if (MatchHitCount(type, threshold, 0, 0)) {
            hits.set();
        }
        if (has_candidates) {
            hits.inplace_and(candidates, batch_rows);
        }
        auto rows = std::make_shared<ColumnVector>(
            std::move(hits), TargetBitmap(batch_rows, true));
        ApplyStructRowValidity(rows.get(),
                               field_meta.get_id(),
                               field_meta.is_nullable(),
                               input,
                               batch_rows);
        result = std::move(rows);
        if (!input) {
            current_pos_ += batch_rows;
        }
        return;
    }
    if (has_candidates && !has_offset_input_ && candidates.none()) {
        // Every row in this sequential batch was excluded by an earlier clause;
        // advance the child cursor without inspecting element offsets or waking
        // index readers.
        inputs_[0]->MoveCursor();
        auto empty_result = std::make_shared<ColumnVector>(
            TargetBitmap(batch_rows, false), TargetBitmap(batch_rows, true));
        ApplyStructRowValidity(empty_result.get(),
                               field_meta.get_id(),
                               field_meta.is_nullable(),
                               input,
                               batch_rows);
        result = std::move(empty_result);
        current_pos_ += batch_rows;
        return;
    }
    const bool can_use_offsets = has_candidates && !has_offset_input_ &&
                                 inputs_[0]->CanUseOffsetsForSequentialBatch();
    const bool consumes_bitmap =
        has_candidates && !has_offset_input_ &&
        (can_use_offsets || SubtreeConsumesBitmapInput(inputs_[0]));
    bool sparse_batch = false;
    MatchBatchOffsets batch_offsets;
    auto& starts = batch_offsets.starts;
    int64_t selected_elements = 0;
    if (consumes_bitmap) {
        int64_t selected_row_count = 0;
        starts.resize(batch_rows + 1);
        struct_element_offsets->CopyRowElementStarts(
            current_pos_, batch_rows, starts.data());
        const int64_t total_elements = starts.back() - starts.front();
        ForEachActiveRow(candidates, 0, batch_rows, [&](int64_t i) {
            ++selected_row_count;
            selected_elements += starts[i + 1] - starts[i];
        });
        if (selected_elements == 0) {
            // Every selected row is empty (or NULL). Quantifier results are
            // constant; skip predicate Eval and do not join its data prefetch.
            // MoveCursor selects/advances the appropriate sequential cursors.
            inputs_[0]->MoveCursor();
            TargetBitmap hits(batch_rows, false);
            if (MatchHitCount(
                    expr_->get_match_type(), expr_->get_count(), 0, 0)) {
                hits.inplace_or(candidates, batch_rows);
            }
            auto empty_result = std::make_shared<ColumnVector>(
                std::move(hits), TargetBitmap(batch_rows, true));
            ApplyStructRowValidity(empty_result.get(),
                                   field_meta.get_id(),
                                   field_meta.is_nullable(),
                                   input,
                                   batch_rows);
            result = std::move(empty_result);
            current_pos_ += batch_rows;
            return;
        }
        // Offsets pay for expansion and random row access. Keep dense batches
        // sequential, and never replace an index query with raw-data gathers.
        // Limit both per-row lookup work and element expansion. Skewed arrays
        // can select few elements while still requiring nearly every row.
        if (total_elements > 0 && selected_elements <= total_elements / 20 &&
            selected_row_count <= batch_rows / 20) {
            sparse_batch = can_use_offsets;
        }
    }
    const bool use_offsets = has_offset_input_ || sparse_batch;
    const bool select_rows = has_candidates && use_offsets;
    OffsetVector selected_rows;
    OffsetVector output_positions;
    const OffsetVector* row_offsets = input;
    if (select_rows) {
        output_positions.reserve(batch_rows);
        if (has_offset_input_) {
            selected_rows.reserve(batch_rows);
        }
        // The mask is indexed by input position, including duplicate IDs.
        ForEachActiveRow(candidates, 0, batch_rows, [&](int64_t i) {
            output_positions.push_back(i);
            if (has_offset_input_) {
                selected_rows.push_back((*input)[i]);
            }
        });
        if (has_offset_input_) {
            row_offsets = &selected_rows;
        }
    }

    int64_t elem_start;
    int64_t elem_count;
    FixedVector<int32_t> element_offsets_storage;
    EvalCtx eval_ctx(context.get_exec_context());

    if (use_offsets) {
        // Expand from the same ranges later used by quantifier reduction.
        // Exact sizing avoids average-length reserve estimates/reallocations.
        if (!sparse_batch) {
            batch_offsets.ranges.resize(row_offsets->size());
            struct_element_offsets->CopyRowElementRanges(
                row_offsets->data(),
                row_offsets->size(),
                batch_offsets.ranges.data());
            for (const auto& range : batch_offsets.ranges) {
                selected_elements += range.second - range.first;
            }
        }
        element_offsets_storage.reserve(selected_elements);
        if (sparse_batch) {
            for (const auto position : output_positions) {
                for (auto element = starts[position];
                     element < starts[position + 1];
                     ++element) {
                    element_offsets_storage.push_back(element);
                }
            }
        } else {
            for (const auto& range : batch_offsets.ranges) {
                for (auto element = range.first; element < range.second;
                     ++element) {
                    element_offsets_storage.push_back(element);
                }
            }
        }
        eval_ctx.set_offset_input(&element_offsets_storage);
        elem_start = 0;
        elem_count = selected_elements;
    } else {
        // Reuse the candidate-counting snapshot, if already acquired.
        if (!starts.empty()) {
            elem_start = starts.front();
            elem_count = starts.back() - starts.front();
        } else {
            elem_start =
                struct_element_offsets->ElementIDRangeOfRow(current_pos_).first;
            elem_count = struct_element_offsets
                             ->ElementIDRangeOfRow(current_pos_ + batch_rows)
                             .first -
                         elem_start;
        }
        eval_ctx.set_input_batch_size(elem_count);
        if (consumes_bitmap) {
            // Keep index/dense execution sequential and expose candidates in
            // the same element coordinates as this batch's result.
            eval_ctx.set_bitmap_input(
                struct_element_offsets->RowBitsetToElementBitset(candidates,
                                                                 current_pos_));
        }
    }

    result = std::make_shared<ColumnVector>(TargetBitmap(batch_rows, false),
                                            TargetBitmap(batch_rows, true));

    auto col_vec = std::dynamic_pointer_cast<ColumnVector>(result);
    TargetBitmapView bitset_view(col_vec->GetRawData(), col_vec->size());

    auto match_type = expr_->get_match_type();
    int64_t threshold = expr_->get_count();

    VectorPtr match_result;
    if (elem_count > 0) {
        inputs_[0]->Eval(eval_ctx, match_result);
    } else if (!use_offsets) {
        // Keep element-level child expressions aligned across all-empty batches.
        inputs_[0]->MoveCursor();
    }
    if (sparse_batch) {
        // Offset Eval and offset short-circuiting leave sequential state alone.
        // Advance every leaf once, including leaves skipped by AND/OR, so the
        // next batch can use either sequential or offset execution safely.
        inputs_[0]->AdvanceSequentialBatch();
    }
    if (match_result == nullptr) {
        AssertInfo(elem_count == 0,
                   "Match child returned empty result for non-empty element "
                   "batch, elem_count={}",
                   elem_count);
        if (MatchHitCount(match_type, threshold, 0, 0)) {
            if (select_rows) {
                for (const auto position : output_positions) {
                    bitset_view[position] = true;
                }
            } else {
                bitset_view.set();
            }
        }
        ApplyStructRowValidity(col_vec.get(),
                               field_meta.get_id(),
                               field_meta.is_nullable(),
                               input,
                               batch_rows);
        if (!has_offset_input_) {
            current_pos_ += batch_rows;
        }
        return;
    }
    auto match_result_col_vec =
        std::dynamic_pointer_cast<ColumnVector>(match_result);
    AssertInfo(match_result_col_vec != nullptr,
               "Match result should be ColumnVector");
    AssertInfo(match_result_col_vec->IsBitmap(),
               "Match result should be bitmap");
    AssertInfo(match_result_col_vec->size() == elem_count,
               "Match predicate result size {} should equal element count {}",
               match_result_col_vec->size(),
               elem_count);
    TargetBitmapView match_result_bitset_view(
        match_result_col_vec->GetRawData(), match_result_col_vec->size());
    TargetBitmapView match_result_valid_view(
        match_result_col_vec->GetValidRawData(), match_result_col_vec->size());

    bool all_valid = match_result_valid_view.all();

    auto dispatch = [&]<bool all_valid_v>() {
        switch (match_type) {
            case MatchType::MatchAny:
                DispatchMatchProcessing<MatchType::MatchAny, all_valid_v>(
                    use_offsets,
                    batch_rows,
                    current_pos_,
                    elem_start,
                    batch_offsets,
                    select_rows ? &output_positions : nullptr,
                    struct_element_offsets.get(),
                    match_result_bitset_view,
                    match_result_valid_view,
                    bitset_view,
                    threshold);
                break;
            case MatchType::MatchAll:
                DispatchMatchProcessing<MatchType::MatchAll, all_valid_v>(
                    use_offsets,
                    batch_rows,
                    current_pos_,
                    elem_start,
                    batch_offsets,
                    select_rows ? &output_positions : nullptr,
                    struct_element_offsets.get(),
                    match_result_bitset_view,
                    match_result_valid_view,
                    bitset_view,
                    threshold);
                break;
            case MatchType::MatchLeast:
                DispatchMatchProcessing<MatchType::MatchLeast, all_valid_v>(
                    use_offsets,
                    batch_rows,
                    current_pos_,
                    elem_start,
                    batch_offsets,
                    select_rows ? &output_positions : nullptr,
                    struct_element_offsets.get(),
                    match_result_bitset_view,
                    match_result_valid_view,
                    bitset_view,
                    threshold);
                break;
            case MatchType::MatchMost:
                DispatchMatchProcessing<MatchType::MatchMost, all_valid_v>(
                    use_offsets,
                    batch_rows,
                    current_pos_,
                    elem_start,
                    batch_offsets,
                    select_rows ? &output_positions : nullptr,
                    struct_element_offsets.get(),
                    match_result_bitset_view,
                    match_result_valid_view,
                    bitset_view,
                    threshold);
                break;
            case MatchType::MatchExact:
                DispatchMatchProcessing<MatchType::MatchExact, all_valid_v>(
                    use_offsets,
                    batch_rows,
                    current_pos_,
                    elem_start,
                    batch_offsets,
                    select_rows ? &output_positions : nullptr,
                    struct_element_offsets.get(),
                    match_result_bitset_view,
                    match_result_valid_view,
                    bitset_view,
                    threshold);
                break;
            default:
                ThrowInfo(UnexpectedError,
                          "Unsupported match type: {}",
                          static_cast<int>(match_type));
        }
    };

    if (all_valid) {
        dispatch.template operator()<true>();
    } else {
        dispatch.template operator()<false>();
    }

    ApplyStructRowValidity(col_vec.get(),
                           field_meta.get_id(),
                           field_meta.is_nullable(),
                           input,
                           batch_rows);
    if (segment_->type() == SegmentType::Growing && !all_valid) {
        const auto covered = inputs_[0]->GrowingTextCoveredRowEnd();
        if (covered < active_count_) {
            TargetBitmapView valid_view(col_vec->GetValidRawData(),
                                        col_vec->size());
            MaskUndeterminedGrowingRows(
                match_type,
                threshold,
                covered,
                use_offsets,
                has_offset_input_,
                batch_rows,
                current_pos_,
                elem_start,
                batch_offsets,
                row_offsets,
                select_rows ? &output_positions : nullptr,
                has_candidates,
                candidates,
                struct_element_offsets.get(),
                match_result_bitset_view,
                match_result_valid_view,
                bitset_view,
                valid_view);
        }
    }
    if (!has_offset_input_) {
        current_pos_ += batch_rows;
    }
}

void
PhyMatchFilterExpr::ApplyStructRowValidity(ColumnVector* col_vec,
                                           FieldId field_id,
                                           bool is_field_nullable,
                                           const OffsetVector* input,
                                           int64_t batch_rows) {
    if (!is_field_nullable) {
        return;
    }
    TargetBitmapView value_view(col_vec->GetRawData(), col_vec->size());
    TargetBitmapView valid_view(col_vec->GetValidRawData(), col_vec->size());
    if (input != nullptr) {
        AssertInfo(static_cast<int64_t>(input->size()) == batch_rows,
                   "offset input size {} does not match batch row count {}",
                   input->size(),
                   batch_rows);
    }
    auto offsets = snapshot_ ? snapshot_->GetStructElementOffsets(field_id)
                             : segment_->GetStructElementOffsets(field_id);
    if (offsets && offsets->HasRowValidity()) {
        // On Sealed segments, NULL struct rows have 0 elements in
        // StructElementOffsetsSealed, so any quantifier where 0 hits out of
        // 0 elements is FALSE (MatchAny, MatchLeast(k>=1), MatchExact(k>=1))
        // already leaves value_view[i] == false. A null-rejecting consumer
        // folds UNKNOWN into FALSE and never observes valid_view distinguishing
        // UNKNOWN from FALSE, so skip the per-row validity loop in O(1).
        if (null_rejecting_ &&
            !MatchHitCount(expr_->get_match_type(), expr_->get_count(), 0, 0)) {
            return;
        }
        for (int64_t i = 0; i < batch_rows; ++i) {
            const auto row_id = input ? (*input)[i] : current_pos_ + i;
            if (!offsets->IsRowValid(row_id)) {
                value_view[i] = false;
                valid_view[i] = false;
            }
        }
        return;
    }
    const auto resources = snapshot_ ? snapshot_->GetDataScanResources(field_id)
                                     : segment_->GetDataScanResources(field_id);
    const auto& column = resources.first;
    AssertInfo(column != nullptr,
               "field {} column must exist when validity is requested",
               field_id.get());
    if (column->IsNullable() && batch_rows > 0) {
        if (input != nullptr) {
            TakeOptions options;
            options.offsets = OffsetView::From(input->data(), batch_rows);
            options.pin_policy = TakePinPolicy::Batch;
            auto result = column->Take(op_ctx_, options);
            AssertInfo(result != nullptr,
                       "field {} does not support validity take",
                       field_id.get());
            for (int64_t i = 0; i < batch_rows; ++i) {
                if (!result->IsValid(i)) {
                    valid_view[i] = false;
                }
            }
        } else {
            if (!row_validity_cursor_) {
                row_validity_column_ = column;
                row_validity_cursor_ = column->Scan(
                    op_ctx_,
                    ScanOptions::ForData(current_pos_, TargetType::None));
            }
            auto* cursor = row_validity_cursor_.get();
            AssertInfo(cursor != nullptr,
                       "field {} does not support validity scan",
                       field_id.get());
            if (cursor->Position() != current_pos_) {
                cursor->Seek(current_pos_);
            }
            int64_t processed = 0;
            ScanBatch batch;
            while (processed < batch_rows) {
                const auto remaining = batch_rows - processed;
                AssertInfo(cursor->Next(
                               remaining, ScanReadMode::ValidityOnly, &batch) &&
                               batch.row_id_start == current_pos_ + processed &&
                               batch.size > 0 && batch.size <= remaining,
                           "Incomplete field validity scan at {}",
                           current_pos_ + processed);
                batch.validity.ApplyMask(valid_view + processed, batch.size);
                processed += batch.size;
            }
        }
    }

    for (int64_t i = 0; i < batch_rows; ++i) {
        if (!valid_view[i]) {
            value_view[i] = false;
        }
    }
}

}  // namespace exec
}  // namespace milvus
