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

#include "exec/expression/MembershipFilterExpr.h"

#include <fmt/core.h>

#include <cstdint>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <type_traits>
#include <utility>

#include "common/Json.h"
#include "exec/expression/ActiveRows.h"
#include "storage/MmapManager.h"

namespace milvus {
namespace exec {

template <typename LogicalExpr, typename ProbePolicy>
void
PhyMembershipFilterExpr<LogicalExpr, ProbePolicy>::Eval(EvalCtx& context,
                                                        VectorPtr& result) {
    // Honor iterative-filter candidate offsets: when the upstream passes an
    // offset input, ExecVisitorImpl must evaluate those candidate rows via
    // ProcessDataByOffsets rather than the first N rows sequentially.
    // Mirrors TermExpr.
    auto eval_guard =
        PrepareLeafEval(context, /*bind_offset_before_wait=*/false);
    if constexpr (kHoldsValues) {
        if (GetExecPath() == ExprExecPath::Constant) {
            auto* input = context.get_offset_input();
            const auto size = GetNextRealBatchSize(input, false);
            if (!size) {
                result = nullptr;
                return;
            }
            const auto& mask = context.get_bitmap_input();
            AssertInfo(
                mask.empty() || mask.size() == static_cast<size_t>(*size),
                "{} bitmap input size {} does not match batch size {}",
                ProbePolicy::kKindName,
                mask.size(),
                *size);
            result = std::make_shared<ColumnVector>(TargetBitmap(*size, false),
                                                    TargetBitmap(*size, true));
            MoveCursor();
            return;
        }
    }
    auto data_type = expr_->column_.data_type_;
    switch (data_type) {
        case DataType::INT8: {
            result = ExecVisitorImpl<int8_t>(context);
            break;
        }
        case DataType::INT16: {
            result = ExecVisitorImpl<int16_t>(context);
            break;
        }
        case DataType::INT32: {
            result = ExecVisitorImpl<int32_t>(context);
            break;
        }
        case DataType::INT64: {
            result = ExecVisitorImpl<int64_t>(context);
            break;
        }
        case DataType::VARCHAR: {
            if constexpr (ProbePolicy::kSupportsVarChar) {
                result = ExecVisitorImpl<std::string_view>(context);
            } else {
                ThrowInfo(ExprInvalid,
                          "{} does not support field data type: {}",
                          ProbePolicy::kKindName,
                          data_type);
            }
            break;
        }
        case DataType::JSON: {
            if constexpr (ProbePolicy::kSupportsJson) {
                result = ExecVisitorImplJson(context);
            } else {
                ThrowInfo(ExprInvalid,
                          "{} does not support field data type: {}",
                          ProbePolicy::kKindName,
                          data_type);
            }
            break;
        }
        default:
            ThrowInfo(ExprInvalid,
                      "{} does not support field data type: {}",
                      ProbePolicy::kKindName,
                      data_type);
    }
}

template <typename LogicalExpr, typename ProbePolicy>
template <typename T>
VectorPtr
PhyMembershipFilterExpr<LogicalExpr, ProbePolicy>::ExecVisitorImpl(
    EvalCtx& context) {
    auto* input = context.get_offset_input();
    const auto& bitmap_input = context.get_bitmap_input();

    if constexpr (kHoldsValues) {
        // Given candidate rows are few. Reading them back from the index costs
        // less than looking the whole set up, if the index can do it.
        if (UseIndexCursor() &&
            !(has_offset_input_ &&
              selected_index_entry_->caps.cheap_value_lookup)) {
            return ExecPredicateIndex<T>(context);
        }
        // Other conditions may have left few rows to test. Suppose that they leave
        // the same share of the batches to come.
        const int64_t batch =
            has_offset_input_ ? input->size() : GetNextBatchSize();
        const int64_t rows =
            bitmap_input.empty() ? batch : bitmap_input.count();
        const int64_t left = has_offset_input_
                                 ? 0
                                 : active_count_ - GetCurrentPosition() - batch;
        probe_.PrepareRowProbe(rows, batch == 0 ? 0 : rows * left / batch);
    }

    // DetermineExecPath() chose an index: read the values of the rows back from
    // it and probe those. A sealed field with neither raw data nor a usable
    // index fails with a clear SegcoreError rather than reading zero rows and
    // tripping the batch-size assertion. Field data being absent is a
    // load/state condition, not the request's fault, so this is a System error
    // and stays retriable.
    if (UseIndexCursor()) {
        return ExecVisitorImplForIndex<T>(context);
    }
    if (segment_->type() == SegmentType::Sealed && !has_field_data_at_init_) {
        ThrowInfo(
            FieldNotLoaded,
            "{} cannot evaluate field {}: raw field data is not loaded and "
            "no scalar index {}",
            ProbePolicy::kKindName,
            field_id_.get(),
            kHoldsValues
                ? "can look the values up"
                : "with a cheap per-row reverse lookup is available "
                  "(a BITMAP index without its offset cache is excluded "
                  "because it reverse-looks-up in O(cardinality) per row; load "
                  "the raw field data or set "
                  "queryNode.indexOffsetCacheEnabled=true)");
    }

    auto next_batch_size = GetNextRealBatchSize(input, false);
    if (!next_batch_size.has_value()) {
        return nullptr;
    }
    auto real_batch_size = *next_batch_size;
    // bitmap_input is indexed by batch-local position below, so a size that
    // disagrees with the batch would silently read past its end.
    AssertInfo(bitmap_input.empty() ||
                   bitmap_input.size() == static_cast<size_t>(real_batch_size),
               "{} bitmap input size {} does not match batch size {}",
               ProbePolicy::kKindName,
               bitmap_input.size(),
               real_batch_size);

    auto res_vec =
        std::make_shared<ColumnVector>(TargetBitmap(real_batch_size, false),
                                       TargetBitmap(real_batch_size, true));
    TargetBitmapView res(res_vec->GetRawData(), real_batch_size);
    TargetBitmapView valid_res(res_vec->GetValidRawData(), real_batch_size);

    int processed_cursor = 0;
    auto execute_sub_batch =
        [ this, &processed_cursor, &
          bitmap_input ]<FilterType filter_type = FilterType::sequential>(
            const T* data,
            ValidityView valid_data,
            const int32_t* offsets,
            const int size,
            TargetBitmapView res,
            TargetBitmapView valid_res) {
        // A null data pointer means evaluation was suppressed because the
        // payload was skipped, the candidate was inactive, or an index
        // reverse-lookup miss already applied its invalid result. Ordinary
        // nullable Scan/Take rows carry a placeholder plus real validity.
        if (data == nullptr) {
            processed_cursor += size;
            return;
        }
        ForEachActiveRow(bitmap_input, processed_cursor, size, [&](int i) {
            auto offset = i;
            if constexpr (filter_type == FilterType::random) {
                offset = (offsets) ? offsets[i] : i;
            }
            if (valid_data && !valid_data[offset]) {
                res[i] = valid_res[i] = false;
                return;
            }
            res[i] = probe_(data[offset]);
        });
        processed_cursor += size;
    };

    int64_t processed_size;
    if (has_offset_input_) {
        processed_size = ProcessDataByOffsetsWithMask<T>(execute_sub_batch,
                                                         std::nullptr_t{},
                                                         input,
                                                         res,
                                                         valid_res,
                                                         bitmap_input);
    } else {
        processed_size = ProcessDataByScan<T>(
            execute_sub_batch, std::nullptr_t{}, res, valid_res);
    }
    AssertInfo(processed_size == real_batch_size,
               "internal error: {} processed rows {} not equal expect batch "
               "size {}",
               ProbePolicy::kKindName,
               processed_size,
               real_batch_size);
    return res_vec;
}

template <typename LogicalExpr, typename ProbePolicy>
template <typename T>
VectorPtr
PhyMembershipFilterExpr<LogicalExpr, ProbePolicy>::ExecVisitorImplForIndex(
    EvalCtx& context) {
    // Index path: recover each value from the selected index's typed
    // value-lookup reader and probe it exactly as the raw-data path would,
    // reusing the framework's mask-aware reverse-lookup helper. An empty
    // candidate mask degenerates to the unmasked behavior, so one code path
    // serves both.
    auto* input = context.get_offset_input();

    auto next_batch_size = GetNextRealBatchSize(input, false);
    if (!next_batch_size.has_value()) {
        return nullptr;
    }
    auto real_batch_size = *next_batch_size;

    auto res_vec =
        std::make_shared<ColumnVector>(TargetBitmap(real_batch_size, false),
                                       TargetBitmap(real_batch_size, true));
    TargetBitmapView res(res_vec->GetRawData(), real_batch_size);
    TargetBitmapView valid_res(res_vec->GetValidRawData(), real_batch_size);

    const auto& bitmap_input = context.get_bitmap_input();
    AssertInfo(bitmap_input.empty() ||
                   bitmap_input.size() == static_cast<size_t>(real_batch_size),
               "{} index path bitmap input size {} does not match batch "
               "size {}",
               ProbePolicy::kKindName,
               bitmap_input.size(),
               real_batch_size);

    auto execute_sub_batch = [this]<FilterType filter_type =
                                        FilterType::sequential>(
        const T* data,
        ValidityView valid_data,
        const int32_t* offsets,
        const int size,
        TargetBitmapView res,
        TargetBitmapView valid_res) {
        // data == nullptr means the helper either pruned an inactive candidate
        // before reverse lookup (leaving false/valid untouched), or found an
        // active missing value (after writing false/invalid). In both cases
        // the reader already owns the result.
        if (data == nullptr) {
            return;
        }
        for (int i = 0; i < size; ++i) {
            auto offset = i;
            if constexpr (filter_type == FilterType::random) {
                offset = (offsets) ? offsets[i] : i;
            }
            if (valid_data && !valid_data[offset]) {
                res[i] = valid_res[i] = false;
                continue;
            }
            res[i] = probe_(data[offset]);
        }
    };

    int64_t processed_size;
    if (has_offset_input_) {
        processed_size = ProcessIndexLookupByOffsetsWithMask<T>(
            execute_sub_batch, input, res, valid_res, bitmap_input);
    } else {
        // No offset input: reverse-look-up the contiguous global row range
        // [current_index_chunk_pos_, +real_batch_size) for this batch, without
        // materializing a per-batch OffsetVector.
        processed_size =
            ProcessIndexLookupSequentialWithMask<T>(execute_sub_batch,
                                                    current_index_chunk_pos_,
                                                    real_batch_size,
                                                    res,
                                                    valid_res,
                                                    bitmap_input);
        // ProcessIndexLookupSequentialWithMask is stateless; advance the index
        // cursor for the next batch. MoveCursor() honors the has_offset_input_
        // guard and, on the ScalarIndex path with no raw data, advances only
        // the index cursor.
        MoveCursor();
    }
    AssertInfo(processed_size == real_batch_size,
               "internal error: {} index path processed rows {} not equal "
               "expect batch size {}",
               ProbePolicy::kKindName,
               processed_size,
               real_batch_size);
    return res_vec;
}

template <typename LogicalExpr, typename ProbePolicy>
template <typename T>
VectorPtr
PhyMembershipFilterExpr<LogicalExpr, ProbePolicy>::ExecPredicateIndex(
    EvalCtx& context) {
    auto* input = context.get_offset_input();
    const auto batch_size = GetNextRealBatchSize(input, false);
    if (!batch_size.has_value()) {
        return nullptr;
    }
    MarkIndexUsedInEval();
    if (cached_result_ == nullptr) {
        const auto* reader = PredicateReader<T>();
        AssertInfo(reader != nullptr && null_reader_ != nullptr,
                   "selected index cannot look up the values of field {}",
                   field_id_.get());
        const auto& values = probe_.template Values<T>();
        auto hits = std::make_shared<TargetBitmap>(
            reader->In(values.size(), values.data()));
        auto valid = std::make_shared<TargetBitmap>(null_reader_->IsNotNull());
        AssertInfo(
            hits->size() == active_count_ && valid->size() == active_count_,
            "index covers {} rows of {}",
            hits->size(),
            active_count_);
        cached_result_ = std::move(hits);
        cached_valid_result_ = std::move(valid);
    }
    if (has_offset_input_) {
        return GatherCachedResultByOffsets(
            *cached_result_, *cached_valid_result_, *input);
    }
    auto result = MoveOrSliceBitmap(*cached_result_,
                                    *cached_valid_result_,
                                    current_index_chunk_pos_,
                                    *batch_size);
    MoveCursor();
    return result;
}

template <typename LogicalExpr, typename ProbePolicy>
template <typename Dummy>
VectorPtr
PhyMembershipFilterExpr<LogicalExpr, ProbePolicy>::ExecVisitorImplJson(
    EvalCtx& context) {
    static_assert(ProbePolicy::kSupportsJson,
                  "JSON probing requires a policy that supports it");
    auto* input = context.get_offset_input();

    // JSON paths are data-path only: DetermineExecPath() never commits to
    // ScalarIndex for JSON (no per-row reverse lookup exists for a JSON path),
    // so an index-only sealed JSON field cannot be probed at all.
    if (segment_->type() == SegmentType::Sealed && !has_field_data_at_init_) {
        ThrowInfo(FieldNotLoaded,
                  "{} cannot evaluate JSON field {}: raw field data is not "
                  "loaded, and a JSON path has no scalar index with a per-row "
                  "reverse lookup; load the raw JSON field data",
                  ProbePolicy::kKindName,
                  field_id_.get());
    }

    const auto& bitmap_input = context.get_bitmap_input();

    auto next_batch_size = GetNextRealBatchSize(input, false);
    if (!next_batch_size.has_value()) {
        return nullptr;
    }
    auto real_batch_size = *next_batch_size;

    auto res_vec =
        std::make_shared<ColumnVector>(TargetBitmap(real_batch_size, false),
                                       TargetBitmap(real_batch_size, true));
    TargetBitmapView res(res_vec->GetRawData(), real_batch_size);
    TargetBitmapView valid_res(res_vec->GetValidRawData(), real_batch_size);

    const auto pointer = milvus::Json::pointer(expr_->column_.nested_path_);
    int processed_cursor = 0;
    auto execute_sub_batch =
        [ this, &processed_cursor, &
          bitmap_input ]<FilterType filter_type = FilterType::sequential>(
            const milvus::Json* data,
            ValidityView valid_data,
            const int32_t* offsets,
            const int size,
            TargetBitmapView res,
            TargetBitmapView valid_res,
            const std::string& pointer) {
        // A null data pointer means evaluation was suppressed because the
        // payload was skipped or the candidate was inactive. Ordinary
        // nullable Scan/Take rows carry a placeholder plus real validity.
        if (data == nullptr) {
            processed_cursor += size;
            return;
        }
        ForEachActiveRow(bitmap_input, processed_cursor, size, [&](int i) {
            auto offset = i;
            if constexpr (filter_type == FilterType::random) {
                offset = (offsets) ? offsets[i] : i;
            }
            if (valid_data && !valid_data[offset]) {
                res[i] = valid_res[i] = false;
                return;
            }
            // STRICTLY TYPED probe: the hash domain has exactly two kinds,
            // int64 (8-byte LE) and raw UTF-8 bytes, and a JSON value is
            // hashed only when it is stored AS that type:
            //   - string -> raw UTF-8 bytes (same as a VARCHAR probe)
            //   - int64  -> 8-byte-LE int64 hash
            //   - double / uint64-beyond-int64 -> NEVER a member (res=false,
            //     valid=true, so `not ...` returns the row). Deliberate
            //     divergence from exact `in`, whose JSON semantics unify
            //     5.0 == 5: no numeric canonicalization rule to keep
            //     bit-identical across every prober/SDK forever.
            //   - missing key / JSON null / bool / object / array -> the
            //     probe has no value: res=false AND valid=false (three-valued).
            // The blob's declared value domains gate the probes themselves,
            // so a JSON string cannot alias an int64-only filter.
            const auto& json = data[offset];
            const auto value = json.at_string_or_int64(pointer);
            switch (value.kind) {
                case JsonStringOrInt64::Kind::String:
                    res[i] = probe_.TestBytesValue(value.string_value.data(),
                                                   value.string_value.size());
                    break;
                case JsonStringOrInt64::Kind::Int64:
                    res[i] = probe_.TestInt64Value(value.int64_value);
                    break;
                case JsonStringOrInt64::Kind::OtherNumber:
                    // A numeric value outside the int64 domain is a definite
                    // non-member, but it is still a valid JSON scalar.
                    break;
                case JsonStringOrInt64::Kind::NoProbeValue:
                    res[i] = valid_res[i] = false;
                    break;
            }
        });
        processed_cursor += size;
    };

    int64_t processed_size;
    if (has_offset_input_) {
        processed_size =
            ProcessDataByOffsetsWithMask<milvus::Json>(execute_sub_batch,
                                                       std::nullptr_t{},
                                                       input,
                                                       res,
                                                       valid_res,
                                                       bitmap_input,
                                                       pointer);
    } else {
        processed_size = ProcessDataByScan<milvus::Json>(
            execute_sub_batch, std::nullptr_t{}, res, valid_res, pointer);
    }
    AssertInfo(processed_size == real_batch_size,
               "internal error: {} json path processed rows {} not equal "
               "expect batch size {}",
               ProbePolicy::kKindName,
               processed_size,
               real_batch_size);
    return res_vec;
}

// The bloom and roaring aliases keep the historical class names so factory
// construction strings and logs stay stable.
template class PhyMembershipFilterExpr<milvus::expr::BloomFilterExpr,
                                       BloomMembershipProbe>;
template class PhyMembershipFilterExpr<milvus::expr::RoaringFilterExpr,
                                       RoaringMembershipProbe>;
template class PhyMembershipFilterExpr<milvus::expr::ValueSetExpr,
                                       ValueSetProbe>;

}  // namespace exec

expr::ValueSetExpr::ValueSetExpr(const ColumnInfo& column,
                                 std::shared_ptr<const ValueSet> values)
    : column_(column),
      values_(ValueSet::FitTo(std::move(values), column.data_type_)) {
}

std::string
expr::ValueSetExpr::ToString() const {
    // The values are user data and can be tens of megabytes.
    return fmt::format("ValueSetExpr:[Column: {}, Values: {}]",
                       column_.ToString(),
                       values_->size());
}

void
expr::ValueSetExpr::GatherInfo(ExprInfo& info) const {
    auto& gathered = info.field_id_to_values[column_.field_id_.get()];
    if (values_->size() == 0) {
        return;
    }
    const auto gather = [&](size_t i) {
        proto::plan::GenericValue value;
        if (values_->type() == ValueSet::Type::Int64) {
            value.set_int64_val(values_->ints()[i]);
        } else {
            value.set_string_val(std::string(values_->strings()[i]));
        }
        gathered.insert(std::move(value));
    };
    // The vector index only tells one value from several, so the two ends stand
    // for the whole set.
    gather(0);
    if (values_->size() > 1) {
        gather(values_->size() - 1);
    }
}
}  // namespace milvus
